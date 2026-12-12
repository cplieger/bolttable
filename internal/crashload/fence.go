package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/cplieger/bolttable/v2"
)

// The write-fence phase: Faults.Commit fails one operation in ten, then
// Faults.AfterMeta fences the open on a commit that reached the file, and
// a close and a writable reopen lift the fence. The fence writes nothing
// to the file, so the rows oracle's checks 4 and 5 judge its images.
func init() { register("write-fence", runWriteFence, nil) }

// The phase's operations: faultOps, every faultEvery-th failed by
// Faults.Commit, then one fenced, then liftedOps on the reopen.
const (
	faultOps   = 30
	faultEvery = 10
	liftedOps  = 10
)

func runWriteFence(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	if err = w.commitFaults(s); err == nil {
		err = w.fenceOne(s)
	}
	if err != nil {
		return closing(s, err)
	}
	if cerr := fencedClose(s); cerr != nil {
		return cerr
	}
	if s, err = w.open(); err != nil {
		return err
	}
	for range liftedOps {
		if err = mustAck(w.update(s, payloadSize(w.ops+1))); err != nil {
			break
		}
	}
	return closing(s, err)
}

// commitFaults runs faultOps operations, failing every faultEvery-th
// through Faults.Commit; any other answer is a workload defect.
func (w *workload) commitFaults(s *store) error {
	for k := 1; k <= faultOps; k++ {
		want := acked
		if k%faultEvery == 0 {
			want, w.failOp = failed, w.ops+1
		}
		o, err := w.update(s, payloadSize(w.ops+1))
		w.failOp = 0
		if err == nil && o != want {
			err = fmt.Errorf("operation %d answered %s, want %s", w.ops, o, want)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// fenceOne runs one operation whose commit Faults.AfterMeta fences: it
// must answer ErrCommitUnknown, and the open must then refuse writes.
func (w *workload) fenceOne(s *store) error {
	w.fenceOp = w.ops + 1
	o, err := w.update(s, payloadSize(w.ops+1))
	w.fenceOp = 0
	switch {
	case err != nil:
		return err
	case o != unknown:
		return fmt.Errorf("operation %d's fenced commit answered %s, want %s", w.ops, o, unknown)
	case !errors.Is(s.db.Err(), bolttable.ErrWriteFenced):
		return fmt.Errorf("operation %d's unknown commit left the open unfenced (Err %v)", w.ops, s.db.Err())
	}
	if err := s.db.Update(context.Background(), func(*bolttable.Tx) error { return nil }); !errors.Is(err, bolttable.ErrWriteFenced) {
		return fmt.Errorf("a write on the fenced open answered %v, want ErrWriteFenced", err)
	}
	return nil
}

// fencedClose closes the fenced open, whose complete close answers the
// fence alone.
func fencedClose(s *store) error {
	err := closeStore(s.db)
	if !errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, bolttable.ErrCloseFailed) {
		return fmt.Errorf("the fenced open's close answered %v, want the fence alone", err)
	}
	return nil
}
