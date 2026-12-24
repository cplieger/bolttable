package bolttable

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

// WriteFenceError is an open's write fence. It matches ErrWriteFenced and
// never ErrCommit, ErrCommitUnknown, ErrClosed or ErrNewerBuild, so it has
// no Unwrap: Cause holds the failure that fenced the open.
type WriteFenceError struct {
	// Cause is the failure that fenced the open: an error wrapping
	// ErrCommitUnknown, a failed remap's included (after it reads are
	// refused too); one wrapping ErrCommit, for a commit the engine did not
	// finish after a memory fault or a panic inside it; or the *PanicError
	// of an engine rollback.
	Cause error
	// At is when the fence latched.
	At time.Time
	// Labels are the operation labels of the fencing commit's calls, in
	// join order: one entry for an Update, one per member for a Batch
	// group. The slice is a copy.
	Labels []string
}

// Error says that writes are fenced, that the store has to be opened
// again, and the cause.
func (e *WriteFenceError) Error() string {
	return fmt.Sprintf("%v; open the store again to write: %v", ErrWriteFenced, e.Cause)
}

// Is reports whether target is ErrWriteFenced.
func (*WriteFenceError) Is(target error) bool { return target == ErrWriteFenced }

// Err reports the open's write fence: nil, or a *WriteFenceError, which
// matches ErrWriteFenced and holds its cause in Cause without wrapping it.
func (db *DB) Err() error {
	if f := db.fenced(); f != nil {
		return f.err
	}
	return nil
}

// fence is a fenced open's state: its error, and the completion channel
// of the delivery a refused writer waits for before it answers.
type fence struct {
	err       *WriteFenceError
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
// writer), the fence and the write health. abandoned is set once an
// engine rollback panicked, after which the engine's close would wait
// forever on its own writer lock.
type writeState struct {
	fence     atomic.Pointer[fence]
	faults    seam.Faults
	health    *WriteHealth
	attempts  uint64
	abandoned atomic.Bool
}

func newWriteState(f seam.Faults) *writeState {
	ws := &writeState{faults: f, health: &WriteHealth{}}
	ws.health.fence = &ws.fence
	return ws
}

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

// attempt counts one physical commit attempt of runs, under the writer.
func (ws *writeState) attempt(runs []*Tx) seam.Commit {
	ws.attempts++
	return seam.Commit{N: ws.attempts, Labels: runLabels(runs)}
}

// runLabels are the operation labels of runs' calls, in join order.
func runLabels(runs []*Tx) []string {
	labels := make([]string, 0, len(runs))
	for _, t := range runs {
		labels = append(labels, labelOf(t.run.caller))
	}
	return labels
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
		db.latch(err, "commit_unknown", runLabels(p.runs))
	case p.interrupted:
		db.latch(err, "commit_interrupted", runLabels(p.runs))
	}
}

// latch publishes the open's fence under the writer. A refused writer waits
// for the chain's last delivery. The first cause wins; a later one is logged
// and dropped.
func (db *DB) latch(cause error, code string, labels []string) {
	f := &fence{err: &WriteFenceError{Cause: cause, At: time.Now(), Labels: labels}, delivered: db.writer.tail}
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
	db.latch(pe, "rollback_panic", nil)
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
