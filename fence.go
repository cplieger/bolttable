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

// Error says that writes are fenced, that a restart or a reopen is
// required, and the cause.
func (e *WriteFenceError) Error() string {
	return fmt.Sprintf("%v; restart or reopen the store to write again: %v", ErrWriteFenced, e.Cause)
}

// Is reports whether target is ErrWriteFenced.
func (*WriteFenceError) Is(target error) bool { return target == ErrWriteFenced }

// Err reports the open's write fence: nil, or a *WriteFenceError, which
// matches ErrWriteFenced and holds its cause in Cause without wrapping it.
// A released pinned DB answers ErrClosed.
func (db *DB) Err() error {
	if db.pin.isReleased() {
		return closedError(db.name)
	}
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
	fenced    chan struct{} // closed when the first fence is published
	faults    seam.Faults
	health    *WriteHealth
	attempts  uint64
	abandoned atomic.Bool
}

// newWriteState is an open's write state recording into h, whose fence
// becomes the open's.
func newWriteState(f seam.Faults, h *WriteHealth) *writeState {
	ws := &writeState{faults: f, health: h, fenced: make(chan struct{})}
	h.fence.Store(&ws.fence)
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
func (ws *writeState) attempt(runs []*Tx, library bool) seam.Commit {
	ws.attempts++
	c := seam.Commit{N: ws.attempts, Library: library}
	if !library {
		c.Labels = runLabels(runs)
	}
	return c
}

// runLabels are the operation labels of runs' calls, in join order.
func runLabels(runs []*Tx) []string {
	labels := make([]string, 0, len(runs))
	for _, t := range runs {
		labels = append(labels, labelOf(t.run.caller))
	}
	return labels
}

// latchHook, nil outside tests, is called after latch steps 2 (the gap
// delivery appended) and 3 (the fence published).
var latchHook func(step int)

// latchUnknown is the fence latch of an unknown commit of p's runs, under
// the writer: the gap delivery appended as p.out, then the latch over its
// completion channel, deferred so a hook between them that ends the
// goroutine still leaves the open fenced. The caller releases the writer
// and runs the delivery it answers.
func (db *DB) latchUnknown(p *physical, cause error) *delivery {
	p.out = db.appendGap(p.runs)
	p.out.answer = cause
	defer db.latch(cause, "commit_unknown", runLabels(p.runs), p.out.done)
	if latchHook != nil {
		latchHook(2)
	}
	return p.out
}

// latchFailed fences the open after p's commit failed with err, under the
// writer: an unknown commit of runs over its gap delivery, which it
// answers for the caller to run once it releases the writer; an unknown
// library commit, which has no revision to report, and a commit the
// engine did not finish, over the delivery tail with no delivery of their
// own. bbolt's public Rollback keeps the pages an unfinished commit took
// out of its in-memory freelist (bbolt v1.5.1 tx.go, nonPhysicalRollback),
// which a later commit would store. Any other failure fences nothing.
func (db *DB) latchFailed(p *physical, err error) *delivery {
	switch {
	case p.unknown && len(p.runs) > 0:
		return db.latchUnknown(p, err)
	case p.unknown:
		db.latch(err, "commit_unknown", nil, db.writer.tail)
	case p.interrupted:
		db.latch(err, "commit_interrupted", runLabels(p.runs), db.writer.tail)
	}
	return nil
}

// latch publishes the open's fence under the writer, with delivered the
// channel a refused writer waits for, and makes the forming group due.
// The first cause wins; a later one is logged and dropped, and the fence
// then waits for its delivery too. The log line and the test hook come
// last, so one that ends the goroutine leaves the latch done.
func (db *DB) latch(cause error, code string, labels []string, delivered <-chan struct{}) {
	f := &fence{err: &WriteFenceError{Cause: cause, At: time.Now(), Labels: labels}, delivered: delivered}
	old := db.ws.fence.Load()
	if old != nil {
		f.err = old.err
	}
	db.ws.fence.Store(f)
	if old == nil {
		close(db.ws.fenced)
	}
	db.writer.groupMu.Lock()
	if g := db.writer.forming; g != nil {
		g.timer.Stop()
		db.dueLocked(g)
	}
	db.writer.groupMu.Unlock()
	if old != nil {
		eventFenceCauseDropped.log(db.writer.logger, code)
	}
	if latchHook != nil {
		latchHook(3)
	}
}

// rollbackPanicked abandons the engine and fences the open after an
// engine rollback panicked, under the writer: the engine's state is
// unknown.
func (db *DB) rollbackPanicked(pe *PanicError) {
	db.ws.abandon(pe)
	db.latch(pe, "rollback_panic", nil, db.writer.tail)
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
