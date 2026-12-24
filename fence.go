package bolttable

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

// Err answers whether the store can be written: nil, or the failure of the
// last save, until one succeeds. After a save whose outcome is unknown, or one
// the engine did not finish, it matches ErrWriteFenced for good: nothing more
// is written until the store is opened again, so the app ends and starts anew.
// It fits a health check as it is.
func (db *DB) Err() error {
	if f := db.fenced(); f != nil {
		return f.err
	}
	if err := db.ws.failed.Load(); err != nil {
		return *err
	}
	return nil
}

// fence is a fenced open's state: its error, and the completion channel
// of the delivery a refused writer waits for before it answers.
type fence struct {
	err       error
	delivered <-chan struct{}
}

// refuse answers the fence once its delivery has finished, or ctx.Err()
// when ctx ends first.
func (f *fence) refuse(ctx context.Context) error {
	select {
	case <-f.delivered:
		return f.err
	default:
	}
	select {
	case <-f.delivered:
		return f.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// writeState is what every physical commit of a writable open reads and
// records: the test faults, the attempt ordinal (written under the
// writer), the fence and the last failure. abandoned is set once an
// engine rollback panicked, after which the engine's close would wait
// forever on its own writer lock.
type writeState struct {
	fence     atomic.Pointer[fence]
	faults    seam.Faults
	failed    atomic.Pointer[error] // the last save's failure, nil once one succeeded
	attempts  uint64
	abandoned atomic.Bool
}

func newWriteState(f seam.Faults) *writeState { return &writeState{faults: f} }

func init() {
	seam.SetFaults = func(o any, f seam.Faults) {
		if opts, ok := o.(*Options); ok {
			opts.faults = f
		}
	}
}

// fenced answers h's fence, nil on an open never fenced or a read-only
// open.
func (h *handle) fenced() *fence {
	if h.ws == nil {
		return nil
	}
	return h.ws.fence.Load()
}

// latchHook, nil outside tests, is called once the fence is published.
var latchHook func()

// latchFailed fences the open after p's commit failed with err, under the
// writer: an unknown commit, and one the engine did not finish, since
// bbolt's public Rollback keeps the pages that commit took out of its
// in-memory freelist (bbolt v1.5.1 tx.go, nonPhysicalRollback), which a
// later commit would store. Any other failure fences nothing.
func (db *DB) latchFailed(p *physical, err error) {
	switch {
	case errors.Is(err, ErrCommitUnknown):
		db.latch(err, "commit_unknown")
	case p.interrupted:
		db.latch(err, "commit_interrupted")
	}
}

// latch publishes the open's fence under the writer. A refused writer waits
// for the chain's last delivery. The first cause wins; a later one is logged
// and dropped.
func (db *DB) latch(cause error, code string) {
	f := &fence{err: fmt.Errorf("%w; open the store again to write: %v", ErrWriteFenced, cause), delivered: db.writer.tail}
	if old := db.ws.fence.Load(); old != nil {
		eventFenceCauseDropped.log(db.writer.logger, code)
		f.err = old.err
	}
	db.ws.fence.Store(f)
	if latchHook != nil {
		latchHook()
	}
	db.writer.groupMu.Lock()
	defer db.writer.groupMu.Unlock()
	if g := db.writer.forming; g != nil {
		g.timer.Stop()
		db.dueLocked(g)
	}
}

// rollbackPanicked abandons the engine and fences the open after an
// engine rollback panicked, under the writer: the engine's state is
// unknown.
func (db *DB) rollbackPanicked(pe *PanicError) {
	db.abandon(pe)
	db.latch(pe, "rollback_panic")
}

// closeAnswer is a closing open's answer once its engine is closed: the
// fence alone after a complete close, joined with closeErr after a failed
// one, closeErr on an open never fenced.
func (h *handle) closeAnswer(closeErr error) error {
	f := h.fenced()
	switch {
	case f == nil:
		return closeErr
	case closeErr == nil:
		return f.err
	}
	return errors.Join(f.err, closeErr)
}
