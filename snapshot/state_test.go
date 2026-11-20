package snapshot

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/go/filesafe"
)

// errStuck is a failure an fsys answers every time, as a read-only volume
// would.
var errStuck = errors.New("injected: read-only file system")

// stateFixture is a fixture whose tree a test puts in an operation's state
// before Recover reads it.
type stateFixture struct {
	*fixture
	resolved Paths
}

func newStateFixture(t *testing.T) *stateFixture {
	t.Helper()
	f := newFixture(t)
	resolved, err := f.paths.resolve()
	if err != nil {
		t.Fatal(err)
	}
	f.takeLocksOnce(t)
	return &stateFixture{fixture: f, resolved: resolved}
}

// put writes content at path.
func put(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// markerOf is the marker an import of parts writes over f's paths, each
// file's live file present at staging unless named in absent.
func (f *stateFixture) markerOf(parts []string, absent ...string) *marker {
	m := &marker{
		Format: markerFormat, Op: opImport, Kind: kindImport, ID: strings.Repeat("ab", 16),
		Started: time.Date(2026, 11, 19, 8, 30, 0, 0, time.UTC), Parts: parts,
	}
	for _, part := range parts {
		live := f.resolved.live(part)
		m.Files = append(m.Files, markerFile{
			Part: part, Live: live, Staged: stagedName(live), PreImport: preImportName(live),
			LiveAbsent: slices.Contains(absent, part),
		})
	}
	return m
}

// writeRecord writes m at path as an import does, answering its bytes.
func writeRecord(t *testing.T, path string, m *marker) []byte {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return raw
}

// afterMarker puts parts in the state an import leaves at its commit
// point: the marker, each live file and its staged file.
func (f *stateFixture) afterMarker(t *testing.T, parts []string) []byte {
	t.Helper()
	for _, part := range parts {
		live := f.resolved.live(part)
		put(t, live, "old "+part)
		put(t, stagedName(live), "new "+part)
	}
	return writeRecord(t, f.resolved.Marker, f.markerOf(parts))
}

// state is part's live, staged and kept files' contents, "-" for absent.
func (f *stateFixture) state(t *testing.T, part string) string {
	t.Helper()
	live := f.resolved.live(part)
	read := func(path string) string {
		b, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return "-"
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	return read(live) + "/" + read(stagedName(live)) + "/" + read(preImportName(live))
}

// keptState puts parts, in swap order, in the state a finished import
// leaves: each new live file, its old file kept, and the kept record,
// answering the record.
func (f *stateFixture) keptState(t *testing.T, parts []string) *marker {
	t.Helper()
	for _, part := range parts {
		live := f.resolved.live(part)
		put(t, live, "new "+part)
		put(t, preImportName(live), "old "+part)
	}
	m := f.markerOf(parts)
	writeRecord(t, f.resolved.Kept, m)
	return m
}

// decideMarkerOf is the marker a revert or a keep (op) of the generation
// kept writes.
func decideMarkerOf(op string, kept *marker) *marker {
	m := &marker{
		Format: markerFormat, Op: op, Kind: kept.Kind, ID: strings.Repeat("ef", 16), Kept: kept.ID,
		Started: kept.Started.Add(time.Hour), Parts: []string{},
	}
	for _, f := range kept.Files {
		if !f.LiveAbsent {
			m.Files = append(m.Files, f)
			m.Parts = append(m.Parts, f.Part)
		}
	}
	return m
}

// blockedCase is a tree Recover can neither finish nor discard: setup
// writes it and answers the paths the blocked state names.
type blockedCase struct {
	setup func(t *testing.T, f *stateFixture) []string
	state string
}

var blockedCases = map[string]blockedCase{
	"stray pre-import": {state: "stray_pre_import", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, f.resolved.Data, "live data")
		put(t, preImportName(f.resolved.Data), "old data")
		return []string{preImportName(f.resolved.Data)}
	}},
	"stray pre-import beside staging": {state: "stray_pre_import", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, f.resolved.Settings, "live settings")
		put(t, preImportName(f.resolved.Settings), "old settings")
		put(t, stagedName(f.resolved.Data), "staged data")
		return []string{preImportName(f.resolved.Settings)}
	}},
	"stray pre-import beside a kept record": {state: "stray_pre_import", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, f.resolved.Settings, "new settings")
		put(t, preImportName(f.resolved.Settings), "old settings")
		writeRecord(t, f.resolved.Kept, f.markerOf([]string{partSettings}))
		put(t, f.resolved.Data, "live data")
		put(t, preImportName(f.resolved.Data), "old data")
		return []string{preImportName(f.resolved.Data)}
	}},
	"marker not JSON": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		put(t, f.resolved.Marker, "not a marker")
		return []string{f.resolved.Marker}
	}},
	"marker cut short": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		raw := f.afterMarker(t, []string{partData})
		put(t, f.resolved.Marker, string(raw[:len(raw)/2]))
		return []string{f.resolved.Marker}
	}},
	"marker over 64 KiB": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		put(t, f.resolved.Marker, `{"format":1,"id":"`+strings.Repeat("a", 64<<10)+`"}`)
		return []string{f.resolved.Marker}
	}},
	"marker with an unknown member": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		raw := f.afterMarker(t, []string{partData})
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		m["journal"] = []string{"x"}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		put(t, f.resolved.Marker, string(b))
		return []string{f.resolved.Marker}
	}},
	"marker of another format": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		m := f.markerOf([]string{partData})
		m.Format = 2
		writeRecord(t, f.resolved.Marker, m)
		return []string{f.resolved.Marker}
	}},
	"marker of an unknown operation": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		m := f.markerOf([]string{partData})
		m.Op = "merge"
		writeRecord(t, f.resolved.Marker, m)
		return []string{f.resolved.Marker}
	}},
	"marker whose files are not its parts": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		m := f.markerOf([]string{partData})
		m.Parts = []string{partSettings}
		writeRecord(t, f.resolved.Marker, m)
		return []string{f.resolved.Marker}
	}},
	"marker without an id": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		m := f.markerOf([]string{partData})
		m.ID = ""
		writeRecord(t, f.resolved.Marker, m)
		return []string{f.resolved.Marker}
	}},
	"marker not JSON beside a kept file": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		put(t, preImportName(f.resolved.Data), "someone's file")
		put(t, f.resolved.Marker, "not a marker")
		return []string{f.resolved.Marker}
	}},
	"kept record not JSON": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, f.resolved.Data, "new data")
		put(t, preImportName(f.resolved.Data), "old data")
		put(t, f.resolved.Kept, "not a record")
		return []string{f.resolved.Kept}
	}},
	"unmatched live file": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partSettings, partData})
		if err := os.Remove(stagedName(f.resolved.Data)); err != nil {
			t.Fatal(err)
		}
		return []string{f.resolved.Marker, f.resolved.Data}
	}},
	"live file gone with its staged file": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		if err := os.Remove(f.resolved.Data); err != nil {
			t.Fatal(err)
		}
		return []string{f.resolved.Marker, f.resolved.Data}
	}},
	"kept file beside a staged file of no live": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, stagedName(f.resolved.Data), "new data")
		writeRecord(t, f.resolved.Marker, f.markerOf([]string{partData}, partData))
		put(t, preImportName(f.resolved.Data), "someone's file")
		return []string{f.resolved.Marker, preImportName(f.resolved.Data)}
	}},
	"finish onto an existing kept file": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		put(t, preImportName(f.resolved.Data), "someone's file")
		return []string{f.resolved.Marker, preImportName(f.resolved.Data)}
	}},
	"finish onto an existing live file": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, stagedName(f.resolved.Data), "new data")
		writeRecord(t, f.resolved.Marker, f.markerOf([]string{partData}, partData))
		put(t, f.resolved.Data, "someone's file")
		return []string{f.resolved.Marker, f.resolved.Data}
	}},
	"path outside Paths": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		m := f.markerOf([]string{partData})
		other := filepath.Join(f.dir, "elsewhere", "product.db")
		m.Files[0].Live, m.Files[0].Staged, m.Files[0].PreImport = other, stagedName(other), preImportName(other)
		writeRecord(t, f.resolved.Marker, m)
		return []string{f.resolved.Marker}
	}},
	"kept record outside Paths": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		m := f.markerOf([]string{partData})
		m.Files[0].PreImport = filepath.Join(f.dir, "elsewhere.pre-import")
		writeRecord(t, f.resolved.Kept, m)
		return []string{f.resolved.Kept}
	}},
	"kept record of another operation": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		other := f.markerOf([]string{partSettings})
		other.ID = strings.Repeat("cd", 16)
		writeRecord(t, f.resolved.Kept, other)
		return []string{f.resolved.Marker, f.resolved.Kept}
	}},
	"unchosen part's pre-import beside a marker": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partSettings})
		put(t, f.resolved.Data, "live data")
		put(t, preImportName(f.resolved.Data), "old data")
		return []string{f.resolved.Marker, preImportName(f.resolved.Data)}
	}},
	"unchosen part's staged file beside a marker": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partSettings})
		put(t, f.resolved.Data, "live data")
		put(t, stagedName(f.resolved.Data), "staged data")
		return []string{f.resolved.Marker, stagedName(f.resolved.Data)}
	}},
	"import marker naming a kept generation": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		f.afterMarker(t, []string{partData})
		m := f.markerOf([]string{partData})
		m.Kept = strings.Repeat("cd", 16)
		writeRecord(t, f.resolved.Marker, m)
		return []string{f.resolved.Marker}
	}},
	"revert marker naming no kept generation": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		dm := decideMarkerOf(opRevert, f.keptState(t, []string{partData}))
		dm.Kept = ""
		writeRecord(t, f.resolved.Marker, dm)
		return []string{f.resolved.Marker}
	}},
	"keep marker with a file nothing set aside": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		dm := decideMarkerOf(opKeep, f.keptState(t, []string{partData}))
		dm.Files[0].LiveAbsent = true
		writeRecord(t, f.resolved.Marker, dm)
		return []string{f.resolved.Marker}
	}},
	"kept record of a revert": {state: "marker_unreadable", setup: func(t *testing.T, f *stateFixture) []string {
		put(t, f.resolved.Data, "new data")
		put(t, preImportName(f.resolved.Data), "old data")
		writeRecord(t, f.resolved.Kept, decideMarkerOf(opRevert, f.markerOf([]string{partData})))
		return []string{f.resolved.Kept}
	}},
	"revert marker of another kept generation": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		dm := decideMarkerOf(opRevert, f.keptState(t, []string{partData}))
		dm.Kept = strings.Repeat("cd", 16)
		writeRecord(t, f.resolved.Marker, dm)
		return []string{f.resolved.Marker, f.resolved.Kept}
	}},
	"keep marker naming other files than its generation": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		dm := decideMarkerOf(opKeep, f.keptState(t, []string{partSettings, partData}))
		dm.Files, dm.Parts = dm.Files[:1], dm.Parts[:1]
		writeRecord(t, f.resolved.Marker, dm)
		return []string{f.resolved.Marker, f.resolved.Kept}
	}},
	"staged file beside a revert marker": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		writeRecord(t, f.resolved.Marker, decideMarkerOf(opRevert, f.keptState(t, []string{partData})))
		put(t, stagedName(f.resolved.Data), "staged data")
		return []string{f.resolved.Marker, stagedName(f.resolved.Data)}
	}},
	"unnamed pre-import beside a keep marker": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		writeRecord(t, f.resolved.Marker, decideMarkerOf(opKeep, f.keptState(t, []string{partData})))
		put(t, f.resolved.Settings, "live settings")
		put(t, preImportName(f.resolved.Settings), "old settings")
		return []string{f.resolved.Marker, preImportName(f.resolved.Settings)}
	}},
	"reverted file with neither its kept nor its live file": {state: "marker_mismatch", setup: func(t *testing.T, f *stateFixture) []string {
		writeRecord(t, f.resolved.Marker, decideMarkerOf(opRevert, f.keptState(t, []string{partData})))
		for _, p := range []string{f.resolved.Data, preImportName(f.resolved.Data)} {
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
		}
		return []string{f.resolved.Marker, f.resolved.Data}
	}},
}

// testBlocked runs every blocked case of state: Recover answers Files, no
// error, the state naming its paths, holds the three locks, and touches no
// file.
func testBlocked(t *testing.T, state string) {
	var ran bool
	for name, c := range blockedCases {
		if c.state != state {
			continue
		}
		ran = true
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			want := c.setup(t, f)
			before := scanTree(t, f.dir)

			files := recoverFixture(t, f.paths)

			o := files.Outcome()
			if o.Blocked == nil {
				t.Fatalf("Outcome = %+v, want blocked %s", o, state)
			}
			if b := o.Blocked; b.State != state || b.Live || b.Err != nil {
				t.Errorf("Blocked = %+v, want a start's %s with no error", b, state)
			}
			if !slices.Equal(o.Blocked.Paths, want) {
				t.Errorf("Blocked.Paths = %v, want %v", o.Blocked.Paths, want)
			}
			if o.Op != "" || o.Committed {
				t.Errorf("Outcome = %+v, want no operation beside the blocked state", o)
			}
			if k, ok := files.Kept(); ok {
				t.Errorf("Kept() = %+v, want none while blocked", k)
			}
			for _, part := range partOrder {
				if files.Lock(part) == nil {
					t.Errorf("Lock(%s) = nil while blocked", part)
				}
				assertLocked(t, f.paths.live(part))
			}
			if after := scanTree(t, f.dir); !maps.Equal(before, after) {
				t.Errorf("Recover touched the tree:\nbefore %v\nafter  %v", before, after)
			}
		})
	}
	if !ran {
		t.Fatalf("no blocked case of %s", state)
	}
}

func TestRecoverStrayPreImportBlocks(t *testing.T) { testBlocked(t, "stray_pre_import") }

func TestRecoverMarkerUnreadableBlocks(t *testing.T) { testBlocked(t, "marker_unreadable") }

func TestRecoverMarkerMismatchBlocks(t *testing.T) { testBlocked(t, "marker_mismatch") }

// failEvery is a hookFS fail that answers err for every call matching
// match, as a fault that persists.
func failEvery(err error, match func(c fsCall) bool) func([]fsCall, fsCall) error {
	return func(_ []fsCall, c fsCall) error {
		if match(c) {
			return err
		}
		return nil
	}
}

func TestRecoverFinishFailedBlocks(t *testing.T) {
	all := []string{partAccounts, partSettings, partData}
	cases := map[string]struct {
		fail func(f *stateFixture) func(c fsCall) bool
		// path is what the state names; files each part's state at the stop.
		path  func(f *stateFixture) string
		files map[string]string
		// kept is whether the kept record was written before the stop.
		kept bool
	}{
		"a staged file's rename": {
			fail: func(f *stateFixture) func(c fsCall) bool {
				return func(c fsCall) bool { return c.op == "rename" && c.paths[0] == stagedName(f.resolved.Settings) }
			},
			path: func(f *stateFixture) string { return f.resolved.Settings },
			files: map[string]string{
				partAccounts: "new accounts/-/old accounts",
				partSettings: "-/new settings/old settings",
				partData:     "old data/new data/-",
			},
		},
		"the kept record's write": {
			fail: func(f *stateFixture) func(c fsCall) bool {
				return func(c fsCall) bool { return c.op == "writeAtomic" && c.paths[0] == f.resolved.Kept }
			},
			path: func(f *stateFixture) string { return f.resolved.Kept },
			files: map[string]string{
				partAccounts: "new accounts/-/old accounts",
				partSettings: "new settings/-/old settings",
				partData:     "new data/-/old data",
			},
		},
		"the marker's removal": {
			fail: func(f *stateFixture) func(c fsCall) bool {
				return func(c fsCall) bool { return c.op == "remove" && c.paths[0] == f.resolved.Marker }
			},
			path: func(f *stateFixture) string { return f.resolved.Marker },
			kept: true,
			files: map[string]string{
				partAccounts: "new accounts/-/old accounts",
				partSettings: "new settings/-/old settings",
				partData:     "new data/-/old data",
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			raw := f.afterMarker(t, all)
			m := f.markerOf(all)

			files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, c.fail(f))})
			if err != nil {
				t.Fatalf("Recover = %v, want Files", err)
			}
			o := files.Outcome()
			b := o.Blocked
			if b == nil {
				t.Fatalf("Outcome = %+v, want finish_failed", o)
			}
			if b.State != "finish_failed" || b.Live || !errors.Is(b.Err, errStuck) {
				t.Errorf("Blocked = %+v, want a start's finish_failed wrapping the failure", b)
			}
			if want := []string{c.path(f)}; !slices.Equal(b.Paths, want) {
				t.Errorf("Blocked.Paths = %v, want %v", b.Paths, want)
			}
			if o.Op != opImport || !o.Committed || !o.Started.Equal(m.Started) || !slices.Equal(o.Parts, all) {
				t.Errorf("Outcome = %+v, want the committed import beside the state", o)
			}
			for part, want := range c.files {
				if got := f.state(t, part); got != want {
					t.Errorf("the %s files at the stop are %s, want %s", part, got, want)
				}
			}
			if b, err := os.ReadFile(f.resolved.Marker); err != nil || string(b) != string(raw) {
				t.Errorf("the marker at the stop = %q, %v; want it kept", b, err)
			}
			if k, ok := files.Kept(); ok != c.kept || ok && !slices.Equal(k.Parts, all) {
				t.Errorf("Kept() = %+v, %v; want a generation %v", k, ok, c.kept)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}

			again := recoverFixture(t, f.paths)
			if o := again.Outcome(); o.Blocked != nil || o.Op != opImport || !o.Committed {
				t.Fatalf("the next start's Outcome = %+v, want the import finished", o)
			}
			for _, part := range all {
				want := "new " + part + "/-/old " + part
				if got := f.state(t, part); got != want {
					t.Errorf("the %s files after the next start are %s, want %s", part, got, want)
				}
			}
			if got, err := os.ReadFile(f.resolved.Kept); err != nil || string(got) != string(raw) {
				t.Errorf("the kept record = %q, %v; want the marker's content", got, err)
			}
		})
	}
}

func TestRecoverDiscardFailureBlocks(t *testing.T) {
	f := newStateFixture(t)
	put(t, f.resolved.Data, "old data")
	staged := stagedName(f.resolved.Data)
	put(t, staged, "new data")

	files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, func(c fsCall) bool {
		return c.op == "remove" && c.paths[0] == staged
	})})
	if err != nil {
		t.Fatalf("Recover = %v, want Files", err)
	}
	t.Cleanup(func() { _ = files.Close() })
	o := files.Outcome()
	if o.Blocked == nil || o.Blocked.State != "finish_failed" || !errors.Is(o.Blocked.Err, errStuck) || !slices.Equal(o.Blocked.Paths, []string{staged}) {
		t.Fatalf("Outcome = %+v, want finish_failed naming %s", o, staged)
	}
	if o.Op != opImport || o.Committed {
		t.Errorf("Outcome = %+v, want an import not committed beside the state", o)
	}
	if got := f.state(t, partData); got != "old data/new data/-" {
		t.Errorf("the data files are %s, want the staged file left", got)
	}
}

func TestRecoverKeptMissing(t *testing.T) {
	f := newStateFixture(t)
	m := f.markerOf([]string{partAccounts, partSettings, partData}, partAccounts)
	writeRecord(t, f.resolved.Kept, m)
	put(t, f.resolved.Settings, "new settings")
	put(t, preImportName(f.resolved.Settings), "old settings")
	put(t, f.resolved.Data, "new data")
	put(t, f.resolved.Accounts, "new accounts")
	before := scanTree(t, f.dir)

	files := recoverFixture(t, f.paths)

	if o := files.Outcome(); o.Blocked != nil || o.Op != "" || o.Committed {
		t.Errorf("Outcome = %+v, want none: the start is allowed", o)
	}
	k, ok := files.Kept()
	if !ok {
		t.Fatal("Kept() names no generation")
	}
	if k.Op != kindImport || !k.Started.Equal(m.Started) {
		t.Errorf("Kept() = %+v, want the import started %v", k, m.Started)
	}
	if want := []string{partSettings, partData}; !slices.Equal(k.Parts, want) {
		t.Errorf("Kept().Parts = %v, want %v", k.Parts, want)
	}
	if want := []string{partData}; !slices.Equal(k.Missing, want) {
		t.Errorf("Kept().Missing = %v, want %v", k.Missing, want)
	}
	if after := scanTree(t, f.dir); !maps.Equal(before, after) {
		t.Errorf("Recover touched the tree:\nbefore %v\nafter  %v", before, after)
	}
}

func TestRecoverFinishesLiveAbsent(t *testing.T) {
	f := newStateFixture(t)
	put(t, stagedName(f.resolved.Data), "new data")
	put(t, f.resolved.Settings, "old settings")
	put(t, stagedName(f.resolved.Settings), "new settings")
	m := f.markerOf([]string{partSettings, partData}, partData)
	raw := writeRecord(t, f.resolved.Marker, m)

	files := recoverFixture(t, f.paths)

	if o := files.Outcome(); o.Blocked != nil || o.Op != opImport || !o.Committed {
		t.Fatalf("Outcome = %+v, want the import finished", o)
	}
	if got := f.state(t, partData); got != "new data/-/-" {
		t.Errorf("the data files are %s, want the imported file and nothing kept", got)
	}
	if got := f.state(t, partSettings); got != "new settings/-/old settings" {
		t.Errorf("the settings files are %s, want the imported file and the old one kept", got)
	}
	if got, err := os.ReadFile(f.resolved.Kept); err != nil || string(got) != string(raw) {
		t.Errorf("the kept record = %q, %v; want the marker's content", got, err)
	}
	k, ok := files.Kept()
	if !ok || !slices.Equal(k.Parts, []string{partSettings}) || len(k.Missing) > 0 {
		t.Errorf("Kept() = %+v, %v; want the settings file kept and nothing missing", k, ok)
	}
}

func TestRecoverDeletesStrandedTemporaries(t *testing.T) {
	f := newStateFixture(t)
	dir := filepath.Dir(f.resolved.Marker)
	temp := filepath.Join(dir, filesafe.TempName())
	put(t, temp, "half a marker")
	other := filepath.Join(dir, "notes.tmp")
	put(t, other, "someone's file")

	files := recoverFixture(t, f.paths)

	if _, err := os.Lstat(temp); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the stranded temporary: %v, want it removed", err)
	}
	if _, err := os.Lstat(other); err != nil {
		t.Errorf("another file beside the marker: %v, want it left", err)
	}
	if o := files.Outcome(); o.Op != "" || o.Blocked != nil {
		t.Errorf("Outcome = %+v, want none: a temporary alone is no import", o)
	}
}

func TestRecoverReadFailureBlocks(t *testing.T) {
	cases := map[string]func(f *stateFixture) (op, path string){
		"the marker":      func(f *stateFixture) (string, string) { return "readBounded", f.resolved.Marker },
		"the kept record": func(f *stateFixture) (string, string) { return "readBounded", f.resolved.Kept },
		"a staged file": func(f *stateFixture) (string, string) {
			return "lstat", stagedName(f.resolved.Settings)
		},
	}
	all := []string{partAccounts, partSettings, partData}
	for name, at := range cases {
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			f.afterMarker(t, all)
			before := scanTree(t, f.dir)
			op, path := at(f)

			files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, func(c fsCall) bool {
				return c.op == op && c.paths[0] == path
			})})
			if err != nil {
				t.Fatalf("Recover = %v, want Files", err)
			}
			b := files.Outcome().Blocked
			if b == nil || b.State != "finish_failed" || !errors.Is(b.Err, errStuck) || !slices.Equal(b.Paths, []string{path}) {
				t.Fatalf("Outcome().Blocked = %v, want finish_failed naming %s", b, path)
			}
			if after := scanTree(t, f.dir); !maps.Equal(before, after) {
				t.Errorf("Recover touched the tree:\nbefore %v\nafter  %v", before, after)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}
			if o := recoverFixture(t, f.paths).Outcome(); o.Blocked != nil || !o.Committed {
				t.Errorf("the next start's Outcome = %+v, want the import finished", o)
			}
		})
	}
}

func TestRecoverFinishesDecision(t *testing.T) {
	parts := []string{partSettings, partData}
	cases := map[string]struct {
		// setup puts the decision part way; want is each part's files after.
		setup func(t *testing.T, f *stateFixture)
		op    string
		want  string
	}{
		"a revert with one file put back": {
			op: opRevert, want: "old %[1]s/-/-",
			setup: func(t *testing.T, f *stateFixture) {
				put(t, f.resolved.Settings, "old settings")
				if err := os.Remove(preImportName(f.resolved.Settings)); err != nil {
					t.Fatal(err)
				}
			},
		},
		"a revert whose kept record is removed": {
			op: opRevert, want: "old %[1]s/-/-",
			setup: func(t *testing.T, f *stateFixture) {
				for _, part := range parts {
					live := f.resolved.live(part)
					put(t, live, "old "+part)
					if err := os.Remove(preImportName(live)); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Remove(f.resolved.Kept); err != nil {
					t.Fatal(err)
				}
			},
		},
		"a keep with one kept file deleted": {
			op: opKeep, want: "new %[1]s/-/-",
			setup: func(t *testing.T, f *stateFixture) {
				if err := os.Remove(preImportName(f.resolved.Data)); err != nil {
					t.Fatal(err)
				}
			},
		},
		"a keep whose kept record is removed": {
			op: opKeep, want: "new %[1]s/-/-",
			setup: func(t *testing.T, f *stateFixture) {
				for _, part := range parts {
					if err := os.Remove(preImportName(f.resolved.live(part))); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Remove(f.resolved.Kept); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newStateFixture(t)
			kept := f.keptState(t, parts)
			dm := decideMarkerOf(c.op, kept)
			writeRecord(t, f.resolved.Marker, dm)
			for _, part := range parts {
				put(t, lockName(preImportName(f.resolved.live(part))), "")
			}
			c.setup(t, f)

			files := recoverFixture(t, f.paths)

			o := files.Outcome()
			if o.Blocked != nil || o.Op != c.op || !o.Committed || !o.Started.Equal(dm.Started) || !slices.Equal(o.Parts, parts) {
				t.Fatalf("Outcome = %+v, want the %s finished", o, c.op)
			}
			for _, part := range parts {
				if got, want := f.state(t, part), fmt.Sprintf(c.want, part); got != want {
					t.Errorf("the %s files are %s, want %s", part, got, want)
				}
				if _, err := os.Lstat(lockName(preImportName(f.resolved.live(part)))); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("the kept %s file's lock: %v, want it removed", part, err)
				}
			}
			for _, p := range []string{f.resolved.Kept, f.resolved.Marker} {
				if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("%s: %v, want it removed", p, err)
				}
			}
			if k, ok := files.Kept(); ok {
				t.Errorf("Kept() = %+v, want none after the %s", k, c.op)
			}
		})
	}
}

func TestRecoverDecisionFailureBlocks(t *testing.T) {
	parts := []string{partSettings, partData}
	for _, op := range decideOps {
		t.Run(op, func(t *testing.T) {
			f := newStateFixture(t)
			writeRecord(t, f.resolved.Marker, decideMarkerOf(op, f.keptState(t, parts)))
			stuck, call, named := preImportName(f.resolved.Data), "remove", preImportName(f.resolved.Data)
			if op == opRevert {
				call, named = "rename", f.resolved.Data
			}

			files, err := recoverFiles(&f.paths, &hookFS{fail: failEvery(errStuck, func(c fsCall) bool {
				return c.op == call && c.paths[0] == stuck
			})})
			if err != nil {
				t.Fatalf("Recover = %v, want Files", err)
			}
			o := files.Outcome()
			b := o.Blocked
			if b == nil || b.State != "finish_failed" || b.Live || !errors.Is(b.Err, errStuck) || !slices.Equal(b.Paths, []string{named}) {
				t.Fatalf("Outcome = %+v, want a start's finish_failed naming %s", o, named)
			}
			if o.Op != op || !o.Committed {
				t.Errorf("Outcome = %+v, want the committed %s beside the state", o, op)
			}
			want := map[string]string{partSettings: "new settings/-/-", partData: "new data/-/old data"}
			if op == opRevert {
				want[partSettings] = "old settings/-/-"
			}
			for part, w := range want {
				if got := f.state(t, part); got != w {
					t.Errorf("the %s files at the stop are %s, want %s", part, got, w)
				}
			}
			for _, p := range []string{f.resolved.Marker, f.resolved.Kept} {
				if _, err := os.Lstat(p); err != nil {
					t.Errorf("%s at the stop: %v, want it kept", p, err)
				}
			}
			if k, ok := files.Kept(); !ok || !slices.Equal(k.Parts, parts) {
				t.Errorf("Kept() = %+v, %v; want the generation its kept record still names", k, ok)
			}
			if err := files.Close(); err != nil {
				t.Fatal(err)
			}

			again := recoverFixture(t, f.paths)
			if o := again.Outcome(); o.Blocked != nil || o.Op != op || !o.Committed {
				t.Fatalf("the next start's Outcome = %+v, want the %s finished", o, op)
			}
			end := "new data/-/-"
			if op == opRevert {
				end = "old data/-/-"
			}
			if got := f.state(t, partData); got != end {
				t.Errorf("the data files after the next start are %s, want %s", got, end)
			}
		})
	}
}
