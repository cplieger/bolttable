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
	// done receives the derive_pending the save answers.
	done chan bool
	seq  uint64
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

// waitFor answers the derive_pending of the save w waits for: false once a
// run reading its commit commits, true once that run fails, bound passes,
// ctx ends, or a quiesce or Close releases it. A nil w answers true at
// once: the save committed while no run could answer it.
func (r *runner[D]) waitFor(ctx context.Context, w *waiter, bound time.Time) bool {
	if w == nil {
		return true
	}
	t := time.NewTimer(time.Until(bound))
	defer t.Stop()
	select {
	case pending := <-w.done:
		return pending
	case <-t.C:
	case <-ctx.Done():
	}
	r.mu.Lock()
	delete(r.waiters, w)
	r.mu.Unlock()
	return true
}

// enqueue registers a save whose commit is numbered seq, or answers nil
// while quiesced or stopped; r.mu is held.
func (r *runner[D]) enqueue(seq uint64) *waiter {
	if r.quiet > 0 || isClosed(r.stop) {
		return nil
	}
	w := &waiter{seq: seq, done: make(chan bool, 1)}
	r.waiters[w] = struct{}{}
	return w
}

// answerWaiters answers pending to every save whose commit is numbered at
// most seq; r.mu is held.
func (r *runner[D]) answerWaiters(seq uint64, pending bool) {
	for w := range r.waiters {
		if w.seq <= seq {
			w.done <- pending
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
	r.answerWaiters(math.MaxUint64, true)
	r.mu.Unlock()
}

func (r *runner[D]) resumeSaves() {
	r.mu.Lock()
	r.quiet--
	r.mu.Unlock()
}
