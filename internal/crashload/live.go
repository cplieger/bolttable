package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// The Live phases. live-open opens a Live whose last hook fails its first
// open, leaving the handle closed with the hook's write committed, and a
// second Open reruns every hook. live-close closes a Live while a pin
// holds its open, so Close drains the pin before it releases the lease.
// live-reopen reopens a Live liveReopens times, its hooks running at each
// open. The rows oracle's checks judge their images.
func init() {
	register("live-open", runLiveOpen, nil)
	register("live-close", runLiveClose, nil)
	register("live-reopen", runLiveReopen, nil)
}

const (
	liveOps     = 10 // each Live open's operations after its hooks
	liveReopens = 2
)

// liveOpenHook, nil outside tests, sees each Live open's cause.
var liveOpenHook func(bolttable.OpenCause)

// openHook is a Live.OnOpen function.
type openHook = func(ctx context.Context, db *bolttable.DB, r bolttable.Report) error

// errHookFault is live-open's failing hook's error.
var errHookFault = errors.New("crashload: a hook failure the next open retries")

// newLive makes a Live over the store, its lease taken, whose first hook
// writes each open's open-<n> mark before any hook writes; with hookOp
// its second runs one operation through the open, then come extra.
func (w *workload) newLive(hookOp bool, extra ...openHook) (*store, error) {
	schema, t, err := declare(w.scratchRev())
	if err != nil {
		return nil, err
	}
	l, err := bolttable.NewLive(context.Background(), storePath(w.dir), schema, w.options())
	if err != nil {
		return nil, err
	}
	hooks := []openHook{w.markLiveOpen}
	if hookOp {
		hooks = append(hooks, w.hookOperation(t))
	}
	for _, fn := range append(hooks, extra...) {
		if err := l.OnOpen(fn); err != nil {
			return nil, errors.Join(err, closeLive(l))
		}
	}
	return &store{live: l, t: t}, nil
}

// openLive is newLive, then the Live's Open; a failed open releases the
// lease.
func (w *workload) openLive(hookOp bool) (*store, error) {
	s, err := w.newLive(hookOp)
	if err != nil {
		return nil, err
	}
	if err := s.live.Open(context.Background()); err != nil {
		return nil, errors.Join(err, closeLive(s.live))
	}
	return s, nil
}

func (w *workload) markLiveOpen(_ context.Context, _ *bolttable.DB, r bolttable.Report) error { //nolint:gocritic // hugeParam: Report by value is the open hook's exported signature
	if liveOpenHook != nil {
		liveOpenHook(r.Cause)
	}
	return w.markOpen()
}

// hookOperation is a hook running the next operation through the open it
// is handed, under the hook's context, before the open admits calls.
func (w *workload) hookOperation(t *tables) openHook {
	return func(ctx context.Context, db *bolttable.DB, _ bolttable.Report) error {
		return mustAck(w.updateIn(ctx, &store{db: db, t: t}, payloadSize(w.ops+1)))
	}
}

func runLiveOpen(w *workload) error {
	failing := true
	s, err := w.newLive(true, func(context.Context, *bolttable.DB, bolttable.Report) error {
		if failing {
			failing = false
			return errHookFault
		}
		return nil
	})
	if err != nil {
		return err
	}
	var cb *bolttable.CallbackError
	if err := s.live.Open(context.Background()); !errors.As(err, &cb) || cb.Kind != bolttable.CallbackOpen || !errors.Is(err, errHookFault) {
		return closing(s, fmt.Errorf("the Open whose hook failed answered %v, want its *CallbackError", err))
	}
	if err := s.live.Open(context.Background()); err != nil {
		return closing(s, fmt.Errorf("the Open after a failed hook: %w", err))
	}
	return closing(s, w.runOps(s, liveOps))
}

func runLiveClose(w *workload) error {
	s, err := w.openLive(false)
	if err != nil {
		return err
	}
	if err = w.runOps(s, liveOps); err != nil {
		return closing(s, err)
	}
	db, release, err := s.live.Pin(context.Background())
	if err != nil {
		return closing(s, err)
	}
	if err = mustAck(w.update(&store{db: db, t: s.t}, payloadSize(w.ops+1))); err != nil {
		release()
		return closing(s, err)
	}
	done := make(chan error, 1)
	go func() { done <- closeLive(s.live) }()
	err = drainStarted(s.live, done)
	release()
	if err != nil {
		return err
	}
	if err = <-done; err != nil {
		return fmt.Errorf("the Live's close: %w", err)
	}
	lock, err := bolttable.TryLockPath(storePath(w.dir), nil)
	if err != nil {
		return fmt.Errorf("the Live's close left the lease held: %w", err)
	}
	return lock.Release()
}

// drainStarted waits until l refuses new calls, as its Close does once it
// drains, and fails when the Close answered first: the pin it was handed
// with keeps the drain waiting.
func drainStarted(l *bolttable.Live, done <-chan error) error {
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := l.View(context.Background(), func(*bolttable.ReadTx) error { return nil }); errors.Is(err, bolttable.ErrClosed) {
			return nil
		}
		select {
		case err := <-done:
			return fmt.Errorf("the Live's Close answered %v while a pin held its open", err)
		case <-tick.C:
		}
	}
}

func runLiveReopen(w *workload) error {
	s, err := w.openLive(true)
	if err != nil {
		return err
	}
	for r := 0; ; r++ {
		if err = w.runOps(s, liveOps); err != nil || r == liveReopens {
			break
		}
		if err = reopenLive(s.live); err != nil {
			break
		}
	}
	return closing(s, err)
}
