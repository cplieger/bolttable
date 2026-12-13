package main

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func TestSequencesPhaseDrawsALogIDPerOperation(t *testing.T) {
	img := runWorkload(t)
	steps := operationSteps(t, between(t, img.marks, "open-7", "open-8"), 486)
	if len(steps) != 30 || slices.ContainsFunc(steps, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the sequences phase ran %v, want 30 single operations", steps)
	}
	rows, log, err := storedSequences(img.dir)
	if err != nil {
		t.Fatal(err)
	}
	if rows != lastOp {
		t.Errorf("rows' sequence is %d, want %d, its highest explicit key", rows, lastOp)
	}
	// Each committed operation drew one log ID; a failed one's rolled back.
	if want := uint64(len(workloadOps()) - fenceFailures); log != want {
		t.Errorf("log's sequence is %d, want %d, one ID per committed operation", log, want)
	}
}

// rowsWithoutLog writes rows 1 to n into a new store with no log row, as
// no workload operation would, and answers its image with each
// operation's start and ack marks.
func rowsWithoutLog(t *testing.T, n uint64) image {
	t.Helper()
	img := runNewStore(t)
	w := &workload{out: &bytes.Buffer{}, dir: img.dir}
	s, err := w.open()
	if err != nil {
		t.Fatal(err)
	}
	err = s.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for i := uint64(1); i <= n; i++ {
			p := payload(1, i, 16)
			if err := s.t.rows.Put(tx, i, &p); err != nil {
				return err
			}
		}
		return nil
	})
	if err := closing(s, err); err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= n; i++ {
		img.marks = append(img.marks, fmt.Sprintf("start-%d", i), fmt.Sprintf("ack-%d", i))
	}
	return img
}

func TestSequenceOracleRefusesASequenceBelowAnAck(t *testing.T) {
	sequences := phaseNamed(t, "sequences").oracle
	img := runWorkload(t)
	if err := sequences.check(img); err != nil {
		t.Fatalf("the whole workload's image fails the sequences check: %v", err)
	}
	if err := sequences.check(image{dir: t.TempDir()}); err != nil {
		t.Errorf("an image with no data file fails the sequences check: %v", err)
	}
	next := lastOp + 1
	ahead := image{dir: img.dir, marks: append(slices.Clip(img.marks), fmt.Sprintf("start-%d", next), fmt.Sprintf("ack-%d", next))}
	if err := sequences.check(ahead); err == nil || !strings.Contains(err.Error(), "table rows") {
		t.Errorf("an acknowledged key above rows' sequence: %v, want the rows refusal", err)
	}
	if err := sequences.check(rowsWithoutLog(t, 10)); err == nil || !strings.Contains(err.Error(), "table log") {
		t.Errorf("ten acknowledged operations over an empty log: %v, want the log refusal", err)
	}
}
