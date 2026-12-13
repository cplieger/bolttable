package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/cplieger/bolttable/v2"
)

// The write-fence phase: Faults.Commit fails one operation in ten, then
// one commit is fenced after its meta write, by the meta-page fault with
// -sync and the engine's syncs on, otherwise by Faults.AfterMeta.
// Live.Reopen lifts the fence and liftedOps operations reuse the pages the
// fenced commit freed; under the meta fault the workload then remounts and
// checks every acknowledged operation through a cold open. The rows
// oracle's checks 4 and 5 judge its images.
func init() { register("write-fence", runWriteFence, nil) }

const (
	faultOps   = 30
	faultEvery = 10
	liftedOps  = 40
	// fenceBase is the operation before the phase's first, above every
	// earlier phase's last in either mode, so the fenced operation's size
	// and deletion are fixed by its number.
	fenceBase = 2000
	fencedOp  = fenceBase + faultOps + 1
	// fencedDeletes is the phase's last 40 KiB row present, which the
	// fenced operation deletes so its commit frees overflow pages the
	// previous meta references.
	fencedDeletes = fenceBase + 28
)

// metaExtents answers the device extents of the store's meta pages as
// fault-arm takes them; tests replace it on a filesystem with no FIEMAP.
var metaExtents = fileMetaExtents

// errNoFiemap is metaExtents' failure on a filesystem that maps no extent.
var errNoFiemap = errors.New("crashload: the filesystem answers no FIEMAP")

func runWriteFence(w *workload) error {
	if w.ops >= fenceBase {
		return fmt.Errorf("the phases before the write fence ran %d operations, not below %d", w.ops, fenceBase)
	}
	w.ops = fenceBase
	s, err := w.openLive(false)
	if err != nil {
		return err
	}
	if err = w.commitFaults(s); err == nil {
		err = w.fenceOne(s)
	}
	if err == nil {
		err = liftFence(s.live)
	}
	if err == nil {
		err = w.runOps(s, liftedOps)
	}
	if err = closing(s, err); err != nil || !w.metaFault() {
		return err
	}
	return w.coldOpen()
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

// fenceOne runs the fenced operation: under the meta-page fault, cleared
// once it answers, when metaFault reports it, else with Faults.AfterMeta
// fencing it.
// It must answer ErrCommitUnknown, and the open must then refuse writes.
func (w *workload) fenceOne(s *store) error {
	if w.metaFault() {
		extents, err := metaExtents(storePath(w.dir))
		if err != nil {
			return fmt.Errorf("the meta pages' extents: %w", err)
		}
		if err := w.request("fault-arm " + strings.Join(extents, " ")); err != nil {
			return err
		}
	} else {
		w.fenceOp = fencedOp
	}
	o, err := w.update(s, payloadSize(fencedOp))
	if w.metaFault() {
		if cerr := w.request("fault-clear"); err == nil {
			err = cerr
		}
	} else {
		w.fenceOp = 0
	}
	switch {
	case err != nil:
		return err
	case o != unknown:
		return fmt.Errorf("operation %d's fenced commit answered %s, want %s", w.ops, o, unknown)
	case !errors.Is(s.writes().Err(), bolttable.ErrWriteFenced):
		return fmt.Errorf("operation %d's unknown commit left the open unfenced (Err %v)", w.ops, s.writes().Err())
	}
	if err := s.writes().Update(context.Background(), func(*bolttable.Tx) error { return nil }); !errors.Is(err, bolttable.ErrWriteFenced) {
		return fmt.Errorf("a write on the fenced open answered %v, want ErrWriteFenced", err)
	}
	return nil
}

// liftFence reopens the fenced Live, which must then serve unfenced.
func liftFence(l *bolttable.Live) error {
	if err := reopenLive(l); err != nil {
		return fmt.Errorf("Live.Reopen of the fenced open: %w", err)
	}
	if err := l.Err(); err != nil {
		return fmt.Errorf("Live.Reopen left Err %w", err)
	}
	return nil
}

// coldOpen asks for a remount once every store is closed, so the next
// open reads the device, and checks through that open that every
// operation acknowledged so far is present.
func (w *workload) coldOpen() error {
	if err := w.request("remount"); err != nil {
		return err
	}
	s, err := w.open()
	if err != nil {
		return err
	}
	var present map[uint64]logged
	err = s.db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		present, err = s.t.readLog(r)
		return err
	})
	for _, i := range w.acked {
		if _, ok := present[i]; err == nil && !ok {
			err = fmt.Errorf("operation %d was acknowledged before the remount and is absent after the cold open", i)
		}
	}
	return closing(s, err)
}
