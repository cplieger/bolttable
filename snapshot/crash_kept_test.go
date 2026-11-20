package snapshot

import (
	"bytes"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// A stop of a revert or a keep, by the state table's rows: before its
// marker's write began the kept generation stands, while the marker is
// written either end is allowed, and after S2 the decision finishes.
type decideRow int

const (
	rowBeforeDecideMarker decideRow = iota
	rowWhileDecideMarker
	rowDuringDecide
)

// startDecide finishes an import of src over the crash double, then runs
// op on its kept generation stopped at call at, -1 for never.
func startDecide(t *testing.T, src *crashSource, op string, at int) *crashRun {
	t.Helper()
	r := startCrash(t, src, crashOptions{at: -1})
	if r.err != nil {
		t.Fatalf("the import = %v", r.err)
	}
	r.keptRecord = readIfPresent(t, r.lf.s.c.paths.Kept)
	r.cfs.arm(t, at)
	_, r.err = r.lf.decide(t.Context(), op)
	return r
}

// decidePoints maps each call index of an uninterrupted op's log, and the
// index past its end, to its row.
func decidePoints(t *testing.T, log []fsCall, p *Paths, root string) []decideRow {
	t.Helper()
	rel, err := filepath.Rel(root, p.Marker)
	if err != nil {
		t.Fatal(err)
	}
	isMarker := func(s string) bool { return s == rel }
	marker := callIndex(log, 0, "atomicCreate", isMarker)
	s2 := callIndex(log, marker, "atomicSyncDir", isMarker) + 1
	if marker < 0 || s2 <= marker || s2 >= len(log) || log[s2].op != "syncDir" {
		t.Fatalf("the decision's calls are not the steps the table names: %v", log)
	}
	rows := make([]decideRow, len(log)+1)
	for i := range rows {
		switch {
		case i <= marker:
			rows[i] = rowBeforeDecideMarker
		case i <= s2:
			rows[i] = rowWhileDecideMarker
		default:
			rows[i] = rowDuringDecide
		}
	}
	return rows
}

// decidedState is each chosen file's state once op has finished.
func decidedState(op string) string {
	if op == opRevert {
		return "old/-/-"
	}
	return "new/-/-"
}

// checkDecideRestart fails t unless what is on disk at restart is row's:
// the kept generation unchanged before the marker, and after S2 each
// chosen file either still kept or already decided.
func (r *crashRun) checkDecideRestart(t *testing.T, op string, st restartState, row decideRow) {
	t.Helper()
	want := []string{"new/-/old"}
	if row == rowDuringDecide {
		want = append(want, decidedState(op))
	}
	if row == rowWhileDecideMarker {
		return
	}
	for _, part := range partOrder {
		allowed := []string{"old/-/-"}
		if slices.Contains(r.src.parts, part) {
			allowed = want
		}
		if !slices.Contains(allowed, st.files[part]) {
			t.Errorf("the %s files at restart are %s, want one of %v", part, st.files[part], allowed)
		}
	}
	if row == rowBeforeDecideMarker {
		checkPresence(t, "the marker", st.marker != nil, presenceAbsent)
		checkPresence(t, "the kept record", st.kept, presencePresent)
	}
}

// checkDecideRecovered fails t unless the next start ended at one of the
// table's two ends for op: the decision finished, when its marker survived
// or the kept record is gone, or the kept generation as the import left
// it; and row allows that end.
func (r *crashRun) checkDecideRecovered(t *testing.T, op string, st restartState, row decideRow, files *Files) {
	t.Helper()
	o := files.Outcome()
	if o.Blocked != nil {
		t.Fatalf("Recover blocked: %v", o.Blocked)
	}
	if left := r.stagingLeft(t); len(left) > 0 {
		t.Errorf("staging left after Recover: %v", left)
	}
	if b := readIfPresent(t, r.lf.s.c.paths.Marker); b != nil {
		t.Errorf("the marker is left after Recover: %s", b)
	}
	decided := st.marker != nil || !st.kept
	switch {
	case row == rowBeforeDecideMarker && decided:
		t.Fatal("a stop before the marker's write decided the kept generation")
	case row == rowDuringDecide && !decided:
		t.Fatal("a stop after the marker's sync left the kept generation")
	}
	chosen, err := swapOrder(r.src.parts)
	if err != nil {
		t.Fatal(err)
	}
	want, keptWant := decidedState(op), []byte(nil)
	if !decided {
		want, keptWant = "new/-/old", r.keptRecord
	}
	for _, part := range partOrder {
		w := "old/-/-"
		if slices.Contains(r.src.parts, part) {
			w = want
		}
		if got := r.fileState(t, part); got != w {
			t.Errorf("the %s files after Recover are %s, want %s", part, got, w)
		}
		pre := preImportName(r.lf.paths.live(part))
		if decided && readIfPresent(t, lockName(pre)) != nil {
			t.Errorf("the kept %s file's lock is left", part)
		}
	}
	if got := readIfPresent(t, r.lf.s.c.paths.Kept); !bytes.Equal(got, keptWant) {
		t.Errorf("the kept record after Recover is %q, want %q", got, keptWant)
	}
	k, kept := files.Kept()
	switch {
	case decided && kept:
		t.Errorf("Kept() = %+v after the %s finished", k, op)
	case !decided && (!kept || k.Op != kindImport || !slices.Equal(k.Parts, chosen) || len(k.Missing) > 0):
		t.Errorf("Kept() = %+v, %v; want the import's generation of %v", k, kept, chosen)
	}
	switch {
	case st.marker != nil && (o.Op != op || !o.Committed || !slices.Equal(o.Parts, chosen)):
		t.Errorf("Outcome = %+v, want a committed %s of %v", o, op, chosen)
	case st.marker == nil && (o.Op != "" || o.Committed):
		t.Errorf("Outcome = %+v, want none", o)
	}
}

// decideAt runs op stopped at call at of its uninterrupted log clean,
// restarts under mode and checks the restart and the next start against
// row.
func decideAt(t *testing.T, src *crashSource, op string, clean []fsCall, at int, mode crashMode, row decideRow) {
	t.Helper()
	r := startDecide(t, src, op, at)
	if at == len(clean) && r.err != nil {
		t.Fatalf("the uninterrupted %s = %v", op, r.err)
	}
	if at < len(clean) && !errors.Is(r.err, errCrash) {
		if ref, ok := errors.AsType[*refusal](r.err); !ok || ref.Code != codeUnfinished {
			t.Fatalf("the stopped %s answered %v, want the crash", op, r.err)
		}
	}
	assertPrefix(t, r.cfs.log(), clean, at)
	st := r.restart(t, mode)
	r.checkDecideRestart(t, op, st, row)
	r.checkDecideRecovered(t, op, st, row, r.recoverRun(t))
}

// testDecideRows stops op at every call in rows, for every mix and mode.
func testDecideRows(t *testing.T, op string, rows ...decideRow) {
	for _, mix := range crashMixes {
		t.Run(strings.Join(mix, "_"), func(t *testing.T) {
			src := newCrashSource(t, mix)
			r := startDecide(t, src, op, -1)
			if r.err != nil {
				t.Fatalf("the uninterrupted %s = %v", op, r.err)
			}
			clean := r.cfs.log()
			points := decidePoints(t, clean, &r.lf.s.c.paths, r.lf.dir)
			var found bool
			for i, row := range points {
				if !slices.Contains(rows, row) {
					continue
				}
				found = true
				for _, mode := range crashModes {
					t.Run(pointName(clean, i)+"_"+mode.name, func(t *testing.T) {
						t.Parallel()
						decideAt(t, src, op, clean, i, mode, row)
					})
				}
			}
			if !found {
				t.Fatalf("no call of the %s is in the rows %v", op, rows)
			}
		})
	}
}

func TestCrashDuringRevert(t *testing.T) { testDecideRows(t, opRevert, rowDuringDecide) }

func TestCrashDuringKeep(t *testing.T) { testDecideRows(t, opKeep, rowDuringDecide) }

func TestCrashRevertOrKeepBeforeMarker(t *testing.T) {
	for _, op := range decideOps {
		t.Run(op, func(t *testing.T) { testDecideRows(t, op, rowBeforeDecideMarker) })
	}
}

// TestCrashRevertOrKeepAtEveryOperation stops each decision at every call
// and past the last, in every mode: the next start ends with the decision
// made or the kept generation as the import left it, never a mix.
func TestCrashRevertOrKeepAtEveryOperation(t *testing.T) {
	for _, op := range decideOps {
		t.Run(op, func(t *testing.T) {
			testDecideRows(t, op, rowBeforeDecideMarker, rowWhileDecideMarker, rowDuringDecide)
		})
	}
}
