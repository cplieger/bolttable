package settingstore

import (
	"context"
	"math"
	"time"
)

// The bounds of a save's wait for its derive run.
const (
	defaultWait = 10 * time.Second
	// deadlineMargin is left before a request's deadline, so the answer is
	// written before the connection's write deadline.
	deadlineMargin = time.Second
)

// waiter is one save waiting for the first run that reads its commit.
type waiter struct {
	done chan waited
	seq  uint64
}

// waited is what a save's wait answers: derive_pending, and the result of
// the run that committed, nil when pending.
type waited struct {
	result  any
	pending bool
}

// waitBound is when a save committed at commit stops waiting for its run:
// commit plus wait (0 is defaultWait), and never later than deadline less
// deadlineMargin when deadline is set.
func waitBound(commit time.Time, wait time.Duration, deadline time.Time) time.Time {
	if wait <= 0 {
		wait = defaultWait
	}
	bound := commit.Add(wait)
	if !deadline.IsZero() {
		if d := deadline.Add(-deadlineMargin); d.Before(bound) {
			return d
		}
	}
	return bound
}

// waitFor answers the derive_pending of the save w waits for, false with
// the run's result once a run reading its commit commits, and true once
// that run fails, bound passes, ctx ends, or a quiesce or Close releases
// it. A nil w answers pending at once: the save committed while no run
// could answer it.
func (r *runner[D]) waitFor(ctx context.Context, w *waiter, bound time.Time) waited {
	if w == nil {
		return waited{pending: true}
	}
	t := time.NewTimer(time.Until(bound))
	defer t.Stop()
	select {
	case got := <-w.done:
		return got
	case <-t.C:
	case <-ctx.Done():
	}
	r.mu.Lock()
	delete(r.waiters, w)
	r.mu.Unlock()
	return waited{pending: true}
}

// enqueue registers a save whose commit is numbered seq, or answers nil
// while quiesced or stopped; r.mu is held.
func (r *runner[D]) enqueue(seq uint64) *waiter {
	if r.quiet > 0 || isClosed(r.stop) {
		return nil
	}
	w := &waiter{seq: seq, done: make(chan waited, 1)}
	r.waiters[w] = struct{}{}
	return w
}

// answerWaiters answers got to every save whose commit is numbered at most
// seq; r.mu is held.
func (r *runner[D]) answerWaiters(seq uint64, got waited) {
	for w := range r.waiters {
		if w.seq <= seq {
			w.done <- got
			delete(r.waiters, w)
		}
	}
}

// quietSaves releases every waiting save as pending, and answers every save
// that commits until resumeSaves at once: an import waits for writes to
// return, never for a run.
func (r *runner[D]) quietSaves() {
	r.mu.Lock()
	r.quiet++
	r.answerWaiters(math.MaxUint64, waited{pending: true})
	r.mu.Unlock()
}

func (r *runner[D]) resumeSaves() {
	r.mu.Lock()
	r.quiet--
	r.mu.Unlock()
}
