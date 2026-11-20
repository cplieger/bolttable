package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/filesafe"
)

// fuzzDir stands for the fixture's directory in a fuzzed record, so a seed
// can name the fixture's own files.
const fuzzDir = "@DIR@"

// errOutsidePaths is guardFS's answer to a change it does not let through.
var errOutsidePaths = errors.New("guardFS: outside the paths")

// guardFS is osFS letting through only changes to the paths admit allows,
// recording every change asked for.
type guardFS struct {
	osFS
	admit   func(path string) bool
	changed []string
	refused []string
}

var _ fsys = (*guardFS)(nil)

func (g *guardFS) let(op string, paths ...string) bool {
	line := op + " " + strings.Join(paths, " ")
	if !slices.ContainsFunc(paths, func(p string) bool { return !g.admit(p) }) {
		g.changed = append(g.changed, line)
		return true
	}
	g.refused = append(g.refused, line)
	return false
}

func (g *guardFS) create(path string) (syncWriter, error) {
	if !g.let("create", path) {
		return nil, errOutsidePaths
	}
	return g.osFS.create(path)
}

func (g *guardFS) rename(from, to string) error {
	if !g.let("rename", from, to) {
		return errOutsidePaths
	}
	return g.osFS.rename(from, to)
}

func (g *guardFS) remove(path string) error {
	if !g.let("remove", path) {
		return errOutsidePaths
	}
	return g.osFS.remove(path)
}

func (g *guardFS) writeAtomic(ctx context.Context, path string, data []byte) error {
	if !g.let("write", path) {
		return errOutsidePaths
	}
	return g.osFS.writeAtomic(ctx, path, data)
}

// syncDir does nothing: durability is the crash double's subject, and a
// sync per input slows the target to a few inputs a second.
func (*guardFS) syncDir(string) error { return nil }

func (g *guardFS) mkdirPrivate(dir string) error {
	if !g.let("mkdir", dir) {
		return errOutsidePaths
	}
	return g.osFS.mkdirPrivate(dir)
}

// FuzzMarker_neverActsOnUnread: whatever the marker's and the kept
// record's bytes and whichever of each part's files are present, Recover
// changes nothing when it answers marker_unreadable or marker_mismatch,
// answers one of those two for a record that is not JSON, and otherwise
// changes only the files Paths names: each part's live, staged and
// .pre-import files and their locks, the marker, the kept record and
// filesafe's temporaries beside those two.
func FuzzMarker_neverActsOnUnread(f *testing.F) {
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	f.Cleanup(func() { slog.SetDefault(orig) })
	data := markerSeed(opImport, kindImport, "", partData)
	both := markerSeed(opImport, kindImport, "", partSettings, partAccounts)
	// Bits per part, in partOrder: live, staged, staged lock, .pre-import.
	const liveAll, stagedData, preData, stagedAccounts = 0x111, 0x200, 0x800, 0x002
	for _, seed := range []struct {
		marker, kept string
		present      uint16
	}{
		{"", "", liveAll},
		{"", "", liveAll | stagedData | 0x400},
		{"", data, liveAll | preData},
		{"", "", liveAll | preData},
		{data, "", liveAll | stagedData},
		{data, "", 0x011 | preData | stagedData},
		{data, "", 0x011 | preData},
		{data, data, liveAll | preData},
		{both, "", liveAll | stagedAccounts | 0x020},
		{strings.ReplaceAll(data, fuzzDir+"/data", fuzzDir+"/elsewhere"), "", liveAll | stagedData},
		{strings.ReplaceAll(data, fuzzDir+"/data", fuzzDir+"/config/../data"), "", liveAll | stagedData},
		{strings.ReplaceAll(data, fuzzDir, "/"), "", liveAll | stagedData},
		{markerSeed(opRevert, kindImport, data, partData), data, liveAll | preData},
		{markerSeed(opKeep, kindImport, data, partData), data, liveAll | preData},
		{"{", "", liveAll | stagedData},
		{data[:len(data)/2], "", liveAll | stagedData},
		{strings.Replace(data, `"format":1`, `"format":1,"extra":1`, 1), "", liveAll | stagedData},
		{"", "not json", liveAll | preData},
		{"null", "", liveAll | stagedData},
		{strings.ReplaceAll(data, fuzzDir+"/data", fuzzDir+"/elsewhere"), "\x04\xaa", 0x311},
	} {
		f.Add([]byte(seed.marker), []byte(seed.kept), seed.present)
	}
	f.Fuzz(func(t *testing.T, markerRaw, keptRaw []byte, present uint16) {
		fx := newFixture(t)
		p, err := fx.paths.resolve()
		if err != nil {
			t.Fatal(err)
		}
		dir := []byte(fx.dir)
		markerRaw, keptRaw = bytes.ReplaceAll(markerRaw, []byte(fuzzDir), dir), bytes.ReplaceAll(keptRaw, []byte(fuzzDir), dir)
		writeFuzzFiles(t, &p, present)
		for path, raw := range map[string][]byte{p.Marker: markerRaw, p.Kept: keptRaw} {
			if len(raw) > 0 {
				if err := os.WriteFile(path, raw, 0o600); err != nil {
					t.Fatal(err)
				}
			}
		}
		before := scanTree(t, fx.dir)
		g := &guardFS{admit: fuzzAdmit(&p)}
		files, err := recoverFiles(&p, g)
		if err != nil {
			t.Fatalf("Recover = %v", err)
		}
		t.Cleanup(func() { _ = files.Close() })
		if len(g.refused) > 0 {
			t.Fatalf("Recover changed files outside its paths: %q", g.refused)
		}
		o := files.Outcome()
		untouched := o.Blocked != nil && (o.Blocked.State == stateMarkerUnreadable || o.Blocked.State == stateMarkerMismatch)
		for _, raw := range [][]byte{markerRaw, keptRaw} {
			if len(raw) > 0 && !json.Valid(raw) && !untouched {
				t.Fatalf("a record %q that is not JSON answers %+v, want marker_unreadable or marker_mismatch", raw, o)
			}
		}
		if !untouched {
			return
		}
		if len(g.changed) > 0 {
			t.Fatalf("Recover answered %s and changed %q", o.Blocked.State, g.changed)
		}
		after := scanTree(t, fx.dir)
		for _, part := range partOrder {
			delete(after, lockName(p.live(part)))
		}
		if !maps.Equal(before, after) {
			t.Fatalf("Recover answered %s and the tree changed:\nbefore %v\nafter  %v", o.Blocked.State, before, after)
		}
	})
}

// markerSeed is a record of op and kind over parts under fuzzDir, deciding
// the generation of the record kept when op is a revert or a keep.
func markerSeed(op, kind, kept string, parts ...string) string {
	p := Paths{
		Data:     fuzzDir + "/data/product.db",
		Accounts: fuzzDir + "/config/accounts.db",
		Settings: fuzzDir + "/config/settings.db",
	}
	m := marker{
		Format: markerFormat, Op: op, Kind: kind, ID: strings.Repeat("ab", 16), Parts: parts,
		Started: time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC),
	}
	if kept != "" {
		var k marker
		if err := json.Unmarshal([]byte(kept), &k); err != nil {
			panic(err)
		}
		m.ID, m.Kept = strings.Repeat("cd", 16), k.ID
	}
	for _, part := range parts {
		live := p.live(part)
		m.Files = append(m.Files, markerFile{Part: part, Live: live, Staged: stagedName(live), PreImport: preImportName(live)})
	}
	raw, err := json.Marshal(&m)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

// writeFuzzFiles writes each of each part's live, staged, staged lock and
// .pre-import files present's bits name, four bits per part in partOrder.
func writeFuzzFiles(t *testing.T, p *Paths, present uint16) {
	t.Helper()
	for i, part := range partOrder {
		live := p.live(part)
		for j, path := range []string{live, stagedName(live), lockName(stagedName(live)), preImportName(live)} {
			if present&(1<<(4*i+j)) == 0 {
				continue
			}
			if err := os.WriteFile(path, fmt.Appendf(nil, "%s file %d", part, j), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// fuzzAdmit allows the paths p names that Recover may change.
func fuzzAdmit(p *Paths) func(string) bool {
	allowed := []string{p.Marker, p.Kept}
	for _, part := range partOrder {
		live := p.live(part)
		allowed = append(allowed, live, stagedName(live), preImportName(live), lockName(stagedName(live)), lockName(preImportName(live)))
	}
	return func(path string) bool {
		if slices.Contains(allowed, path) {
			return true
		}
		dir := filepath.Dir(path)
		return (dir == filepath.Dir(p.Marker) || dir == filepath.Dir(p.Kept)) && filesafe.IsPackageTemp(filepath.Base(path))
	}
}
