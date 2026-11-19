package changefeed

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/cplieger/bolttable"
)

// The wait before committing again a flag whose commit failed, doubling
// from signalRetryFirst to signalRetryMax: a swapping handle reopens within
// that time, and a closed one costs one failed call per signalRetryMax.
const (
	signalRetryFirst = 10 * time.Millisecond
	signalRetryMax   = 5 * time.Second
)

// signalRun is the goroutine committing Signal flags: started by the first
// Start, ended by Shutdown.
type signalRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	shut   bool
}

// signalMark is the mark Feed.Signal commits for k: its first mark, or ""
// when it claims none.
func (k *kindSpec) signalMark() string {
	if len(k.marks) == 0 {
		return ""
	}
	return k.marks[0]
}

// Signal announces a commit-less event of a logged source's Signal kind:
// it sets the kind's pending flag and returns at once, so a burst is one
// flag and no call blocks. The feed's goroutine commits each flag as one
// transaction carrying only the kind's first mark, which then reaches
// OnCommit and the log like any commit; a failed commit keeps the flag, and
// it is committed once the source is open again. A source that is not a
// logged source of the feed, a kind it does not declare, a Rows kind and a
// kind that claims no mark are refused and logged at ERROR. After Shutdown
// no flag is committed.
func (f *Feed) Signal(source, kind string) {
	s := f.byName[source]
	if s == nil || !s.spec.logged {
		f.logger.Error("changefeed: Signal for a source that is not a logged source of the feed", "source", source, "kind", kind)
		return
	}
	i := slices.Index(s.names, kind)
	switch {
	case i < 0:
		f.logger.Error("changefeed: Signal of a kind its source does not declare", "source", source, "kind", kind)
	case s.kinds[i].rows != nil:
		f.logger.Error("changefeed: Signal of a Rows kind, whose rows only a commit changes", "source", source, "kind", kind)
	case s.signalMarks[i] == "":
		f.logger.Error("changefeed: Signal of a kind that claims no mark", "source", source, "kind", kind)
	default:
		s.pending.Or(1 << (s.first + i))
		f.nudge()
	}
}

// startSignals starts the signal goroutine once, unless Shutdown ran.
func (f *Feed) startSignals() {
	r := &f.signals
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.shut || r.done != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel, r.done = cancel, make(chan struct{})
	go f.runSignals(ctx, r.done)
}

func (f *Feed) nudge() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// runSignals commits the pending flags at each nudge, and again after a
// growing wait while a commit fails, until ctx ends.
func (f *Feed) runSignals(ctx context.Context, done chan struct{}) {
	defer close(done)
	retry := time.NewTimer(signalRetryMax)
	retry.Stop()
	var delay time.Duration
	for {
		select {
		case <-ctx.Done():
			return
		case <-f.wake:
		case <-retry.C:
		}
		if f.commitSignals(ctx) {
			delay = 0
			retry.Stop()
			continue
		}
		delay = min(max(2*delay, signalRetryFirst), signalRetryMax)
		retry.Reset(delay)
	}
}

// commitSignals commits every pending flag, each as its own transaction,
// and reports whether every commit succeeded; a failed one's flag is set
// again.
func (f *Feed) commitSignals(ctx context.Context) bool {
	ok := true
	for _, s := range f.sources {
		bits := s.pending.Swap(0)
		for i := range s.names {
			bit := uint64(1) << (s.first + i)
			if bits&bit == 0 {
				continue
			}
			if !f.commitSignal(ctx, s, i) {
				s.pending.Or(bit)
				ok = false
			}
		}
	}
	return ok
}

// commitSignal commits kind i of s as one mark-only transaction. A handle
// not started, closed or swapping defers the flag with a DEBUG line; any
// other failure but the feed's shutdown is logged at ERROR.
func (f *Feed) commitSignal(ctx context.Context, s *source, i int) bool {
	live := s.handle()
	err := errNotStarted
	if live != nil {
		err = live.Update(ctx, func(tx *bolttable.Tx) error {
			tx.Mark(s.signalMarks[i])
			return nil
		})
	}
	switch {
	case err == nil:
		return true
	case ctx.Err() != nil:
	case errors.Is(err, errNotStarted), errors.Is(err, bolttable.ErrClosed):
		f.logger.Debug("changefeed: signal commit deferred until the source opens", "source", s.spec.Name, "kind", s.names[i], "err", err)
	default:
		f.logger.Error("changefeed: signal commit failed; the flag stays pending", "source", s.spec.Name, "kind", s.names[i], "err", err)
	}
	return false
}

// Shutdown stops the goroutine committing Signal flags and waits for it to
// return until ctx ends, answering ctx's error then. A pending flag is not
// committed. A second Shutdown waits as the first.
func (f *Feed) Shutdown(ctx context.Context) error {
	r := &f.signals
	r.mu.Lock()
	r.shut = true
	cancel, done := r.cancel, r.done
	r.mu.Unlock()
	if done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
