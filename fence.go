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

type fence struct {
	err       *WriteFenceError
	delivered <-chan struct{}
}

// An already completed delivery wins before the cancellation check.
// Otherwise wait for either delivery or context cancellation.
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

type writeState struct {
	fence     atomic.Pointer[fence]
	fenced    chan struct{} // closed when the first fence is published
	faults    seam.Faults
	health    *WriteHealth
	attempts  uint64
	abandoned atomic.Bool
}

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

func runLabels(runs []*Tx) []string {
	labels := make([]string, 0, len(runs))
	for _, t := range runs {
		labels = append(labels, t.run.label)
	}
	return labels
}

// latchHook, nil outside tests, is called after latch steps 2 (an
// unknown commit's gap delivery appended) and 3 (the fence published).
var latchHook func(step int)

// Hold the writer lock from the fence check through latch to avoid
// closing fenced twice. Make the forming group due before logging or
// running the hook, which can exit the goroutine.
func (db *DB) latch(cause error, labels []string, delivered <-chan struct{}, dropped string) {
	db.ws.fence.Store(&fence{err: &WriteFenceError{Cause: cause, At: time.Now(), Labels: labels}, delivered: delivered})
	close(db.ws.fenced)
	db.writer.groupMu.Lock()
	if g := db.writer.forming; g != nil {
		g.timer.Stop()
		db.dueLocked(g)
	}
	db.writer.groupMu.Unlock()
	if dropped != "" {
		eventFenceCauseDropped.log(db.writer.logger, dropped)
	}
	if latchHook != nil {
		latchHook(3)
	}
}

// DB.publish owns placement of the fence during a commit.
func (db *DB) rollbackPanicked(p *physical, pe *PanicError) {
	db.ws.abandon()
	if p.inStep {
		p.incident = pe
		return
	}
	db.latch(pe, nil, db.writer.tail, "")
}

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
