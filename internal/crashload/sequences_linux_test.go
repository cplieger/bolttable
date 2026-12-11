package main

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// storedSequences answers the sequences of rows and log in the store in
// dir, opened read-only.
func storedSequences(t *testing.T, dir string) (rows, log uint64) {
	t.Helper()
	s, tb, err := declare()
	if err != nil {
		t.Fatal(err)
	}
	db, err := bolttable.OpenReadOnly(t.Context(), storePath(dir), s, bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closeReadDB(db) }()
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) (err error) {
		if rows, err = tb.rows.Sequence(r); err != nil {
			return err
		}
		log, err = tb.log.Sequence(r)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return rows, log
}

func TestSequencesPhaseDrawsALogIDPerOperation(t *testing.T) {
	img := runWorkload(t)
	open := slices.Index(img.marks, "open-7")
	if open < 0 {
		t.Fatalf("the workload wrote no open-7 mark")
	}
	steps := operationSteps(t, img.marks[open+1:], 486)
	if len(steps) != 30 || slices.ContainsFunc(steps, func(s []uint64) bool { return len(s) != 1 }) {
		t.Errorf("the sequences phase ran %v, want 30 single operations", steps)
	}
	rows, log := storedSequences(t, img.dir)
	if rows != 515 {
		t.Errorf("rows' sequence is %d, want 515, its highest explicit key", rows)
	}
	// Each of the 515 operations committed once and drew one log ID.
	if log != 515 {
		t.Errorf("log's sequence is %d, want 515, one ID per operation", log)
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
	ahead := image{dir: img.dir, marks: append(slices.Clip(img.marks), "start-600", "ack-600")}
	if err := sequences.check(ahead); err == nil || !strings.Contains(err.Error(), "table rows") {
		t.Errorf("an acknowledged key above rows' sequence: %v, want the rows refusal", err)
	}
	if err := sequences.check(rowsWithoutLog(t, 10)); err == nil || !strings.Contains(err.Error(), "table log") {
		t.Errorf("ten acknowledged operations over an empty log: %v, want the log refusal", err)
	}
}
