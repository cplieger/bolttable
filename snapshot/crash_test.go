package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/filesafe"
)

// crashMixes are the part mixes every crash test imports.
var crashMixes = [][]string{
	{partData},
	{partSettings},
	{partSettings, partAccounts},
	{partData, partSettings, partAccounts},
}

// A crash point's row of the README's "What a crash leaves" table: what
// the last completed fsync was when the process stopped.
type crashRow int

const (
	rowBeforeStaging crashRow = iota
	rowMidStaging
	rowWhileMarker
	rowAfterMarker
	rowRenameToS2a
	rowS2aToS3
	rowAfterRenames
	rowAfterKept
	rowAfterMarkerRemoved
)

// presence is whether a record must be on disk at restart.
type presence int

const (
	presenceAny presence = iota
	presenceAbsent
	presencePresent
)

// rowSpec is a row's "on disk at restart": each chosen file's state
// (live/staged/pre-import, each "old", "new", "partial" or "-") and
// whether the marker, the kept record and any staged file, staged lock or
// filesafe temporary are there.
type rowSpec struct {
	name    string
	files   []string
	marker  presence
	kept    presence
	staging presence
}

var (
	stagingStates     = []string{"old/-/-", "old/new/-", "old/partial/-"}
	rollForwardStates = []string{"old/new/-", "-/new/old", "new/-/old"}
	finishedStates    = []string{"new/-/old"}
)

var rowSpecs = map[crashRow]rowSpec{
	rowBeforeStaging:      {name: "before staging", files: []string{"old/-/-"}, marker: presenceAbsent, kept: presenceAbsent, staging: presenceAbsent},
	rowMidStaging:         {name: "mid-staging", files: stagingStates, marker: presenceAbsent, kept: presenceAbsent},
	rowWhileMarker:        {name: "while the marker is written", files: stagingStates, marker: presenceAny, kept: presenceAbsent},
	rowAfterMarker:        {name: "after the marker", files: []string{"old/new/-"}, marker: presencePresent, kept: presenceAbsent, staging: presencePresent},
	rowRenameToS2a:        {name: "between a first rename and its S2a", files: rollForwardStates, marker: presencePresent, kept: presenceAbsent, staging: presencePresent},
	rowS2aToS3:            {name: "between S2a and S3", files: rollForwardStates, marker: presencePresent, kept: presenceAbsent, staging: presencePresent},
	rowAfterRenames:       {name: "after the renames", files: finishedStates, marker: presencePresent, kept: presenceAny, staging: presencePresent},
	rowAfterKept:          {name: "after the kept record", files: finishedStates, marker: presenceAny, kept: presencePresent},
	rowAfterMarkerRemoved: {name: "after the marker's removal", files: finishedStates, marker: presenceAbsent, kept: presencePresent, staging: presenceAbsent},
}

// crashSource is one replace a crash run makes: by default an import of
// an archive of a mix's parts, with each part's bytes.
type crashSource struct {
	entries map[string][]byte
	// written takes each chosen part's new bytes from what the run wrote
	// to its staged file, for a source whose staged bytes are not an
	// archive entry.
	written bool
	// fresh is each chosen part's content where its new file's bytes are
	// not known ahead: one Open made, or one a reopen wrote into.
	fresh map[string]map[string]string
	// run makes the replace; nil imports archive's parts.
	run func(ctx context.Context, lf *liveFixture) error
	// edit changes the config before the handles open.
	edit    func(t *testing.T, c *engineConfig)
	name    string
	kind    string
	archive []byte
	parts   []string
	// absent are parts whose live file does not exist before the replace.
	absent []string
}

func newCrashSource(t *testing.T, parts []string) *crashSource {
	t.Helper()
	src := &crashSource{archive: sourceArchive(t, parts...), parts: parts, kind: kindImport}
	src.entries = archiveEntries(t, src.archive)
	return src
}

// archiveEntries is each part's bytes in archive.
func archiveEntries(t *testing.T, archive []byte) map[string][]byte {
	t.Helper()
	entries := map[string][]byte{}
	tr := tar.NewReader(bytes.NewReader(archive))
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		entries[strings.TrimSuffix(hdr.Name, ".db")] = body
	}
	return entries
}

// crashRun is one import over the crash double, stopped at a call.
type crashRun struct {
	lf     *liveFixture
	cfs    *crashFS
	src    *crashSource
	before map[string][]byte
	// keptRecord is the import's kept record, before a decision runs.
	keptRecord []byte
	err        error
}

// crashOptions shape a crash run.
type crashOptions struct {
	// edit changes the config before the handles open.
	edit func(c *engineConfig, cfs *crashFS)
	// at is the call the process stops at, -1 for none.
	at int
}

func startCrash(t *testing.T, src *crashSource, o crashOptions) *crashRun {
	t.Helper()
	var cfs *crashFS
	lf := importFixture(t, liveOptions{unopened: src.absent, edit: func(c *engineConfig) {
		root := filepath.Dir(filepath.Dir(c.paths.Data))
		cfs = newCrashFS(t, root, filepath.Dir(c.paths.Data), filepath.Dir(c.paths.Accounts))
		c.fs = cfs
		c.logger = slog.New(slog.DiscardHandler)
		if src.edit != nil {
			src.edit(t, c)
		}
		if o.edit != nil {
			o.edit(c, cfs)
		}
	}})
	r := &crashRun{lf: lf, cfs: cfs, src: src, before: map[string][]byte{}}
	for _, part := range partOrder {
		r.before[part] = readIfPresent(t, lf.paths.live(part))
	}
	cfs.arm(t, o.at)
	if src.run != nil {
		r.err = src.run(t.Context(), lf)
	} else {
		_, r.err = lf.run(t.Context(), src.archive, src.parts, false, false)
	}
	return r
}

// oldState is part's files when nothing replaced them: its live file as
// before, or none when the replace began with no live file.
func (r *crashRun) oldState(part string) string {
	if r.before[part] == nil {
		return "-/-/-"
	}
	return "old/-/-"
}

// finishedState is a chosen part's files once its replace finished: the
// new file live, the replaced one kept, none for a part with no live file.
func (r *crashRun) finishedState(part string) string {
	if r.before[part] == nil {
		return "new/-/-"
	}
	return "new/-/old"
}

// absentStates are states as a part with no live file has them: no old
// live file, and nothing set aside.
func absentStates(states []string) []string {
	var out []string
	for _, st := range states {
		f := strings.Split(st, "/")
		for i := range f {
			if f[i] == "old" {
				f[i] = "-"
			}
		}
		if s := strings.Join(f, "/"); !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// cleanLog is the calls an uninterrupted import of src makes.
func cleanLog(t *testing.T, src *crashSource) []fsCall {
	t.Helper()
	r := startCrash(t, src, crashOptions{at: -1})
	if r.err != nil {
		t.Fatalf("the uninterrupted import = %v", r.err)
	}
	return r.cfs.log()
}

// restartState is what the dead process left on disk after a restart.
type restartState struct {
	files   map[string]string
	marker  []byte
	kept    bool
	staging bool
}

// restart closes the dead process's handles and locks and rewrites the
// tree as mode leaves it, answering what is on disk.
func (r *crashRun) restart(t *testing.T, mode crashMode) restartState {
	t.Helper()
	for _, part := range partOrder {
		if err := r.lf.c.part(part).live.Close(); err != nil {
			t.Fatalf("close the %s handle: %v", part, err)
		}
	}
	if err := r.lf.files.Close(); err != nil {
		t.Fatalf("release the locks: %v", err)
	}
	r.cfs.restart(t, mode)
	st := restartState{files: map[string]string{}}
	for _, part := range partOrder {
		st.files[part] = r.fileState(t, part)
	}
	st.marker = readIfPresent(t, r.lf.s.c.paths.Marker)
	st.kept = readIfPresent(t, r.lf.s.c.paths.Kept) != nil
	st.staging = len(r.stagingLeft(t)) > 0
	return st
}

// readIfPresent is the file at path, nil when absent.
func readIfPresent(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// fileState is part's live, staged and kept files, each "old" (the file
// before the import), "new" (the archive's part), "partial" (a prefix of
// it), "other" or "-" (absent).
func (r *crashRun) fileState(t *testing.T, part string) string {
	t.Helper()
	live := r.lf.paths.live(part)
	return r.content(t, part, live) + "/" + r.content(t, part, stagedName(live)) + "/" + r.content(t, part, preImportName(live))
}

func (r *crashRun) content(t *testing.T, part, path string) string {
	t.Helper()
	b := readIfPresent(t, path)
	entry, chosen := r.src.entries[part]
	if r.src.written && slices.Contains(r.src.parts, part) {
		// The run writes each staged file whole between two calls, so what it
		// wrote is the whole new file.
		entry, _ = r.cfs.written(stagedName(r.lf.paths.live(part)))
	}
	switch {
	case b == nil:
		return "-"
	case r.before[part] != nil && bytes.Equal(b, r.before[part]):
		return "old"
	case chosen && len(entry) > 0 && bytes.Equal(b, entry):
		return "new"
	case chosen && bytes.HasPrefix(entry, b):
		return "partial"
	}
	if want, ok := r.src.fresh[part]; ok {
		// A new file Open made or reopened is whole once Open returns, since
		// bbolt syncs it, so only the empty file create made is partial.
		if len(b) == 0 {
			return "partial"
		}
		if maps.Equal(walkFile(t, path), want) {
			return "new"
		}
	}
	return "other"
}

// stagingLeft is every staged file, staged lock and filesafe temporary in
// the live files' directories.
func (r *crashRun) stagingLeft(t *testing.T) []string {
	t.Helper()
	var left []string
	for _, dir := range []string{filepath.Dir(r.lf.paths.Data), filepath.Dir(r.lf.paths.Accounts)} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			n := e.Name()
			if isStaged(n) || strings.HasSuffix(n, ".import.lock") || filesafe.IsPackageTemp(n) {
				left = append(left, filepath.Join(dir, n))
			}
		}
	}
	return left
}

// checkRestart fails t unless what is on disk is spec's row: each chosen
// file in one of its states, every other file untouched.
func (r *crashRun) checkRestart(t *testing.T, st restartState, spec *rowSpec) {
	t.Helper()
	for _, part := range partOrder {
		want := []string{r.oldState(part)}
		if slices.Contains(r.src.parts, part) {
			want = spec.files
			if r.before[part] == nil {
				want = absentStates(want)
			}
		}
		if !slices.Contains(want, st.files[part]) {
			t.Errorf("%s: the %s files at restart are %s, want one of %v", spec.name, part, st.files[part], want)
		}
	}
	checkPresence(t, spec.name+": the marker", st.marker != nil, spec.marker)
	checkPresence(t, spec.name+": the kept record", st.kept, spec.kept)
	checkPresence(t, spec.name+": staging", st.staging, spec.staging)
}

func checkPresence(t *testing.T, what string, present bool, want presence) {
	t.Helper()
	switch {
	case want == presencePresent && !present:
		t.Errorf("%s is absent at restart", what)
	case want == presenceAbsent && present:
		t.Errorf("%s is present at restart", what)
	}
}

// recoverRun is the next start's Recover over what the crash left.
func (r *crashRun) recoverRun(t *testing.T) *Files {
	t.Helper()
	files, err := Recover(r.lf.paths)
	if err != nil {
		t.Fatalf("Recover = %v", err)
	}
	t.Cleanup(func() { _ = files.Close() })
	return files
}

// checkRecovered fails t unless Recover left one of the two outcomes the
// state table allows: the import finished, when the marker or the kept
// record survived the crash, or every live file as before with no staging,
// and the Outcome and Kept that say which.
func (r *crashRun) checkRecovered(t *testing.T, st restartState, files *Files) {
	t.Helper()
	o := files.Outcome()
	if o.Blocked != nil {
		t.Fatalf("Recover blocked: %v", o.Blocked)
	}
	for _, part := range partOrder {
		live := r.lf.paths.live(part)
		if _, err := os.Lstat(lockName(live)); err != nil {
			t.Errorf("the %s file's lock: %v", part, err)
		}
	}
	if left := r.stagingLeft(t); len(left) > 0 {
		t.Errorf("staging left after Recover: %v", left)
	}
	if b := readIfPresent(t, r.lf.s.c.paths.Marker); b != nil {
		t.Errorf("the marker is left after Recover: %s", b)
	}
	if st.marker != nil || st.kept {
		r.checkFinished(t, st, files)
		return
	}
	r.checkDiscarded(t, st, files)
}

// checkFinished fails t unless the import is finished: each chosen file
// the archive's part with the replaced file as its .pre-import, the kept
// record the marker's content.
func (r *crashRun) checkFinished(t *testing.T, st restartState, files *Files) {
	t.Helper()
	for _, part := range partOrder {
		want := r.oldState(part)
		if slices.Contains(r.src.parts, part) {
			want = r.finishedState(part)
		}
		if got := r.fileState(t, part); got != want {
			t.Errorf("the %s files after Recover are %s, want %s", part, got, want)
		}
	}
	record, ok := r.cfs.atomicData(r.lf.s.c.paths.Marker)
	if !ok {
		t.Fatal("the import wrote no marker")
	}
	var m marker
	if err := json.Unmarshal(record, &m); err != nil {
		t.Fatal(err)
	}
	if got := readIfPresent(t, r.lf.s.c.paths.Kept); !bytes.Equal(got, record) {
		t.Errorf("the kept record is %s, want the marker's content %s", got, record)
	}
	o := files.Outcome()
	if st.marker != nil {
		if o.Op != opImport || !o.Committed || !o.Started.Equal(m.Started) || !slices.Equal(o.Parts, m.Parts) {
			t.Errorf("Outcome = %+v, want a committed import started %v of %v", o, m.Started, m.Parts)
		}
	} else if o.Op != "" || o.Committed {
		t.Errorf("Outcome = %+v, want none: the import had finished", o)
	}
	k, ok := files.Kept()
	if !ok {
		t.Fatal("Kept() names no generation")
	}
	chosen, err := swapOrder(r.src.parts)
	if err != nil {
		t.Fatal(err)
	}
	kept := []string{}
	for _, part := range chosen {
		if r.before[part] != nil {
			kept = append(kept, part)
		}
	}
	if k.Op != r.src.kind || !k.Started.Equal(m.Started) || !slices.Equal(k.Parts, kept) || len(k.Missing) > 0 {
		t.Errorf("Kept() = %+v, want the %s started %v keeping %v", k, r.src.kind, m.Started, kept)
	}
}

// checkDiscarded fails t unless every file is as before the import and
// the Outcome names a discarded import exactly when staging was left.
func (r *crashRun) checkDiscarded(t *testing.T, st restartState, files *Files) {
	t.Helper()
	for _, part := range partOrder {
		if got := r.fileState(t, part); got != r.oldState(part) {
			t.Errorf("the %s files after Recover are %s, want the file as before", part, got)
		}
	}
	if readIfPresent(t, r.lf.s.c.paths.Kept) != nil {
		t.Error("a kept record after a discarded import")
	}
	o := files.Outcome()
	switch {
	case st.staging && (o.Op != opImport || o.Committed):
		t.Errorf("Outcome = %+v, want an import not committed", o)
	case !st.staging && (o.Op != "" || o.Committed):
		t.Errorf("Outcome = %+v, want none: nothing was left", o)
	}
	if k, ok := files.Kept(); ok {
		t.Errorf("Kept() = %+v, want none", k)
	}
}

// crashPoints maps each call index of an uninterrupted import's log, and
// the index past its end, to the row a stop there leaves.
func crashPoints(t *testing.T, log []fsCall, p *Paths, root string) []crashRow {
	t.Helper()
	rel := func(path string) func(string) bool {
		r, err := filepath.Rel(root, path)
		if err != nil {
			t.Fatal(err)
		}
		return func(s string) bool { return s == r }
	}
	anyPath := func(string) bool { return true }
	stage := callIndex(log, 0, "create", isStaged)
	marker := callIndex(log, 0, "atomicCreate", rel(p.Marker))
	s2 := callIndex(log, marker, "atomicSyncDir", rel(p.Marker)) + 1
	// A file with nothing to set aside syncs its directory before its one
	// rename.
	firstSwap := s2 + 1
	firstRename := callIndex(log, s2, "rename", anyPath)
	kept := callIndex(log, 0, "atomicCreate", rel(p.Kept))
	s4 := callIndex(log, kept, "atomicSyncDir", rel(p.Kept)) + 1
	if stage < 0 || marker < stage || s2 <= marker || log[s2].op != "syncDir" || firstRename < firstSwap || firstRename > firstSwap+1 || kept < firstRename || log[s4].op != "syncDir" {
		t.Fatalf("the import's calls are not the steps the table names: %v", log)
	}
	rows := make([]crashRow, len(log)+1)
	for i := range rows {
		switch {
		case i <= stage:
			rows[i] = rowBeforeStaging
		case i < marker:
			rows[i] = rowMidStaging
		case i <= s2:
			rows[i] = rowWhileMarker
		case i == firstSwap:
			rows[i] = rowAfterMarker
		case i < kept && log[i].op == "syncDir" && log[i-1].op == "rename" && isPreImport(log[i-1].paths[1]):
			rows[i] = rowRenameToS2a
		case i < kept:
			rows[i] = rowS2aToS3
		case i <= s4:
			rows[i] = rowAfterRenames
		case i < len(log):
			rows[i] = rowAfterKept
		default:
			rows[i] = rowAfterMarkerRemoved
		}
	}
	return rows
}

// pointName names crash point i of log.
func pointName(log []fsCall, i int) string {
	if i == len(log) {
		return fmt.Sprintf("%02d_after_the_import", i)
	}
	return fmt.Sprintf("%02d_%s", i, log[i].op)
}

// assertPrefix fails t unless the run's calls up to the stop are the
// uninterrupted import's.
func assertPrefix(t *testing.T, got, clean []fsCall, at int) {
	t.Helper()
	n := min(at+1, len(clean))
	if len(got) < n || !slices.EqualFunc(got[:n], clean[:n], func(a, b fsCall) bool {
		return a.op == b.op && slices.Equal(a.paths, b.paths)
	}) {
		t.Fatalf("the run's calls %v are not the uninterrupted import's %v", got, clean[:n])
	}
}

// crashAt runs src's import stopped at call at, restarts it under mode,
// checks the restart against spec when given, then Recover.
func crashAt(t *testing.T, src *crashSource, clean []fsCall, at int, mode crashMode, spec *rowSpec) {
	t.Helper()
	r := startCrash(t, src, crashOptions{at: at})
	if at == len(clean) && r.err != nil {
		t.Fatalf("the uninterrupted import = %v", r.err)
	}
	if at < len(clean) && !errors.Is(r.err, errCrash) {
		if ref, ok := errors.AsType[*refusal](r.err); !ok || ref.Code != codeUnfinished {
			t.Fatalf("the stopped import answered %v, want the crash", r.err)
		}
	}
	assertPrefix(t, r.cfs.log(), clean, at)
	st := r.restart(t, mode)
	if spec != nil {
		r.checkRestart(t, st, spec)
	}
	r.checkRecovered(t, st, r.recoverRun(t))
}

// testCrashRow crashes every mix's import at each call of row, in every
// mode.
func testCrashRow(t *testing.T, row crashRow) {
	spec := rowSpecs[row]
	for _, mix := range crashMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			src := newCrashSource(t, mix)
			clean := cleanLog(t, src)
			probe := importFixture(t, liveOptions{})
			points := crashPoints(t, clean, &probe.s.c.paths, probe.dir)
			var found bool
			for i, r := range points {
				if r != row {
					continue
				}
				found = true
				for _, mode := range crashModes {
					t.Run(pointName(clean, i)+"_"+mode.name, func(t *testing.T) {
						t.Parallel()
						crashAt(t, src, clean, i, mode, &spec)
					})
				}
			}
			if !found {
				t.Fatalf("no call of the import is in the row %s", spec.name)
			}
		})
	}
}

func TestCrashBeforeStaging(t *testing.T) { testCrashRow(t, rowBeforeStaging) }

func TestCrashMidStaging(t *testing.T) {
	testCrashRow(t, rowMidStaging)
	for _, mix := range crashMixes {
		for _, which := range []string{"first", "last"} {
			t.Run("validation_of_the_"+which+"_part_"+strings.Join(mix, "_"), func(t *testing.T) {
				src := newCrashSource(t, mix)
				chosen, err := swapOrder(mix)
				if err != nil {
					t.Fatal(err)
				}
				stopIn := chosen[0]
				if which == "last" {
					stopIn = chosen[len(chosen)-1]
				}
				for _, mode := range crashModes {
					t.Run(mode.name, func(t *testing.T) {
						t.Parallel()
						r := startCrash(t, src, crashOptions{at: -1, edit: func(c *engineConfig, cfs *crashFS) {
							c.part(stopIn).validate = func(context.Context, *bolttable.DB) ([]fieldError, error) {
								cfs.stop()
								return nil, errCrash
							}
						}})
						if !errors.Is(r.err, errCrash) {
							t.Fatalf("the import answered %v, want the crash", r.err)
						}
						st := r.restart(t, mode)
						spec := rowSpecs[rowMidStaging]
						r.checkRestart(t, st, &spec)
						if mode.keep != nil && !st.staging {
							t.Error("a stop in validation left no staged file at restart")
						}
						r.checkRecovered(t, st, r.recoverRun(t))
					})
				}
			})
		}
	}
}

func TestCrashWhileMarkerWritten(t *testing.T) { testCrashRow(t, rowWhileMarker) }

func TestCrashAfterMarkerBeforeRename(t *testing.T) { testCrashRow(t, rowAfterMarker) }

func TestCrashBetweenFirstRenameAndS2a(t *testing.T) { testCrashRow(t, rowRenameToS2a) }

func TestCrashBetweenS2aAndS3(t *testing.T) { testCrashRow(t, rowS2aToS3) }

func TestCrashAfterRenames(t *testing.T) { testCrashRow(t, rowAfterRenames) }

func TestCrashAfterKeptRecord(t *testing.T) { testCrashRow(t, rowAfterKept) }

func TestCrashAfterMarkerRemoved(t *testing.T) { testCrashRow(t, rowAfterMarkerRemoved) }

// TestCrashBetweenRenamesReordered stops the import once every file is
// renamed and before S3, on a file system that persists the last file's
// second rename and drops every other uncovered operation: S2a made its
// first rename durable, so the replaced file survives as its .pre-import.
// secondRenameOnly persists each staged file's rename to its live path
// and drops every other uncovered operation, the set-aside rename before it
// included.
var secondRenameOnly = crashMode{name: "reordered", keep: func(op crashOp) bool {
	return op.kind == entryRename && isStaged(op.from) && !isPreImport(op.to)
}}

func TestCrashBetweenRenamesReordered(t *testing.T) {
	for _, mix := range crashMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			src := newCrashSource(t, mix)
			clean := cleanLog(t, src)
			last := -1
			for i, c := range clean {
				if c.op == "rename" && isStaged(c.paths[0]) {
					last = i
				}
			}
			if last < 0 {
				t.Fatalf("the import renamed no staged file: %v", clean)
			}
			r := startCrash(t, src, crashOptions{at: last + 1})
			assertPrefix(t, r.cfs.log(), clean, last+1)
			st := r.restart(t, secondRenameOnly)
			chosen, err := swapOrder(mix)
			if err != nil {
				t.Fatal(err)
			}
			lastPart := chosen[len(chosen)-1]
			if got := st.files[lastPart]; got != "new/-/old" {
				t.Fatalf("the %s files at restart are %s, want the archive's part live and the replaced file kept", lastPart, got)
			}
			r.checkRecovered(t, st, r.recoverRun(t))
		})
	}
}

// TestCrashAtEveryOperation stops each mix's import at every call and past
// the last, in every mode: the next start's files are the archive's parts
// with the replaced files kept, or every file as before with no staging,
// never a mix, and every live file's lock file remains.
func TestCrashAtEveryOperation(t *testing.T) {
	for _, mix := range crashMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			src := newCrashSource(t, mix)
			clean := cleanLog(t, src)
			for i := range len(clean) + 1 {
				for _, mode := range crashModes {
					t.Run(pointName(clean, i)+"_"+mode.name, func(t *testing.T) {
						t.Parallel()
						crashAt(t, src, clean, i, mode, nil)
					})
				}
			}
		})
	}
}

// TestCrashDuringRecover stops a start's Recover at each of its calls, in
// every mode, while it finishes a committed import and while it discards
// an uncommitted one: the start after it ends at the same files.
func TestCrashDuringRecover(t *testing.T) {
	all := []string{partAccounts, partSettings, partData}
	cases := map[string]struct {
		setup func(t *testing.T, f *stateFixture) []byte
		// want is every part's files at the end; kept whether the marker's
		// content is the kept record.
		want string
		kept bool
	}{
		"finishing a committed import": {
			setup: func(t *testing.T, f *stateFixture) []byte { return f.afterMarker(t, all) },
			want:  "new %[1]s/-/old %[1]s", kept: true,
		},
		"discarding an uncommitted import": {
			setup: func(t *testing.T, f *stateFixture) []byte {
				for _, part := range all {
					live := f.resolved.live(part)
					put(t, live, "old "+part)
					put(t, stagedName(live), "new "+part)
					put(t, lockName(stagedName(live)), "")
				}
				return nil
			},
			want: "old %[1]s/-/-",
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			start := func(t *testing.T, at int) (*stateFixture, *crashFS, []byte) {
				f := newStateFixture(t)
				raw := c.setup(t, f)
				cfs := newCrashFS(t, f.dir, filepath.Dir(f.resolved.Data), filepath.Dir(f.resolved.Accounts))
				cfs.arm(t, at)
				files, err := recoverFiles(&f.paths, cfs)
				if err != nil {
					t.Fatalf("Recover = %v", err)
				}
				if err := files.Close(); err != nil {
					t.Fatal(err)
				}
				return f, cfs, raw
			}
			_, clean, _ := start(t, -1)
			log := clean.log()
			for i := range len(log) + 1 {
				for _, mode := range crashModes {
					t.Run(pointName(log, i)+"_"+mode.name, func(t *testing.T) {
						t.Parallel()
						f, cfs, raw := start(t, i)
						cfs.restart(t, mode)
						files := recoverFixture(t, f.paths)
						if b := files.Outcome().Blocked; b != nil {
							t.Fatalf("the next start blocked: %v", b)
						}
						for _, part := range all {
							if got, want := f.state(t, part), fmt.Sprintf(c.want, part); got != want {
								t.Errorf("the %s files are %s, want %s", part, got, want)
							}
							if _, err := os.Lstat(lockName(stagedName(f.resolved.live(part)))); !errors.Is(err, fs.ErrNotExist) {
								t.Errorf("the staged %s lock: %v, want it removed", part, err)
							}
						}
						if b := readIfPresent(t, f.resolved.Marker); b != nil {
							t.Errorf("the marker is left: %s", b)
						}
						switch got := readIfPresent(t, f.resolved.Kept); {
						case c.kept && !bytes.Equal(got, raw):
							t.Errorf("the kept record = %q, want the marker's content %q", got, raw)
						case !c.kept && got != nil:
							t.Errorf("a kept record %q after a discarded import", got)
						}
						_, kept := files.Kept()
						if kept != c.kept {
							t.Errorf("Kept() reports a generation: %v, want %v", kept, c.kept)
						}
						if o := files.Outcome(); i == len(log) && o.Op != "" {
							t.Errorf("the start after a finished Recover reports %+v, want nothing left to do", o)
						}
					})
				}
			}
		})
	}
}
