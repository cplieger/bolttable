package settingstore

import (
	"context"
	"errors"
	"maps"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/cplieger/bolttable"
)

// retryInterval is how long a failed run waits before it runs again; a var
// so tests shorten it.
var retryInterval = 30 * time.Second

// deriveSpec is product state computed from the committed document.
type deriveSpec[D any] struct {
	// live is the product file's handle; each of its opens makes a run due.
	live *bolttable.Live
	// run recomputes the product state from doc in one transaction on live,
	// keyed by rev, and records rev there; prev is the document that state
	// was derived from when the runner knows it, nil otherwise, and changed
	// each section's last write time. It answers the result a save that
	// waited for it carries.
	run func(ctx context.Context, doc, prev *D, rev tag, changed map[string]time.Time) (any, error)
	// result is false when the result type is struct{}, which no save
	// carries.
	result bool
	// wait bounds how long a save waits for its run; 0 is defaultWait.
	wait time.Duration
}

// saveHint is what a save's own run may take as prev: the document the save
// replaced, served as it was, and its tag. Any later save or open clears it,
// so a hint always belongs to the document the next run reads.
type saveHint[D any] struct {
	prev D
	from tag
}

// runner makes the derive runs of one store, one at a time, on its own
// goroutine. Store.mu is never taken while mu is held.
type runner[D any] struct {
	spec *deriveSpec[D]
	stop chan struct{}
	done chan struct{}
	// wake is a coalescing signal: a trigger, or the end of a hold.
	wake chan struct{}
	// The fields below are guarded by mu.
	hint *saveHint[D]
	err  error
	// waiters are the saves waiting for a run that reads their commit.
	waiters map[*waiter]struct{}
	// idle is closed when the run in flight returns; nil while none runs.
	idle   chan struct{}
	cancel context.CancelFunc
	// ok is the tag of the last run that committed in this process, zero
	// before one has.
	ok   tag
	held int
	// quiet counts the quiesces under which a save answers at once.
	quiet    int
	mu       sync.Mutex
	stopOnce sync.Once
	due      bool
}

// job is one run: the document of one open and what it may take as prev.
type job[D any] struct {
	prev *D
	// product is the product handle's Opened when the run started, which
	// tells an ErrClosed of its swap from one of anything else.
	product <-chan struct{}
	changed map[string]time.Time
	doc     D
	rev     tag
	// seq is the number of the state doc was read from.
	seq uint64
}

func newRunner[D any](spec *deriveSpec[D]) *runner[D] {
	return &runner[D]{
		spec: spec, stop: make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1),
		waiters: map[*waiter]struct{}{},
	}
}

func (r *runner[D]) poke() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// opened makes a run due after an open of either handle; no run after it
// may take a save's prev, since the open read a file the product state may
// not be derived from.
func (r *runner[D]) opened() {
	r.mu.Lock()
	r.due, r.hint = true, nil
	r.mu.Unlock()
	r.poke()
}

// saved makes a run due after a save replaced from by the state numbered
// seq, answering the save's waiter (see waitFor). Only a run that covers
// this save alone may take its prev.
func (r *runner[D]) saved(from *opened[D], seq uint64) *waiter {
	r.mu.Lock()
	if r.due {
		r.hint = nil
	} else {
		r.hint = &saveHint[D]{prev: cloneDoc(&from.snap.Document), from: from.docTag()}
	}
	r.due = true
	w := r.enqueue(seq)
	r.mu.Unlock()
	r.poke()
	return w
}

// holdRuns keeps the runner from starting a run until releaseRuns, cancels
// the run in flight and waits for it to return until ctx ends, when it
// releases the hold and answers ctx's error.
func (r *runner[D]) holdRuns(ctx context.Context) error {
	r.mu.Lock()
	r.held++
	if r.cancel != nil {
		r.cancel()
	}
	idle := r.idle
	r.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		r.releaseRuns()
		return ctx.Err()
	}
}

func (r *runner[D]) releaseRuns() {
	r.mu.Lock()
	r.held--
	r.mu.Unlock()
	r.poke()
}

// derive runs the runner until Close, waiting between runs on what can
// make the next one possible: a trigger, a hold's end, the retry, or the
// next open of the handle a run waits for.
func (s *Store[D]) derive() {
	r := s.runner
	defer close(r.done)
	retry := time.NewTimer(retryInterval)
	retry.Stop()
	defer retry.Stop()
	for {
		j, settings, product := s.nextRun()
		if j == nil {
			select {
			case <-r.stop:
				return
			case <-r.wake:
			case <-settings:
			case <-product:
			case <-retry.C:
				r.mu.Lock()
				r.due = r.due || r.err != nil
				r.mu.Unlock()
			}
			continue
		}
		if s.execute(j) {
			retry.Reset(retryInterval)
		}
	}
}

// nextRun answers the run to make now, or nil with the channels of the
// handles it waits for to open (nil for one it does not wait for). A run is
// made only while both handles are open, with the open settings file's
// document: on a closed settings handle Current answers the defaults, and
// product state is never derived from them.
func (s *Store[D]) nextRun() (j *job[D], settings, product <-chan struct{}) {
	r := s.runner
	s.mu.Lock()
	defer s.mu.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-r.stop:
		return nil, nil, nil
	default:
	}
	if !r.due || r.held > 0 {
		return nil, nil, nil
	}
	o, ok := s.served()
	if !ok {
		return nil, s.c.live.Opened(), nil
	}
	product = r.spec.live.Opened()
	if !isClosed(product) {
		return nil, nil, product
	}
	j = &job[D]{product: product, doc: cloneDoc(&o.snap.Document), rev: o.docTag(), changed: maps.Clone(o.row.Changed), seq: o.seq}
	if h := r.hint; h != nil && r.ok == h.from {
		j.prev = &h.prev
	}
	r.due, r.hint, r.idle = false, nil, make(chan struct{})
	return j, nil, nil
}

// execute makes the run j and records its outcome, answering whether it
// failed and is retried; either outcome answers the saves whose commit j
// read. A run that answers ErrClosed because the product handle closed
// under it, or whose context the runner cancelled, stays due with no log
// and answers no save: the handle's next open, or the hold's end, runs it
// again.
func (s *Store[D]) execute(j *job[D]) (failed bool) {
	r := s.runner
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.mu.Lock()
	r.cancel = cancel
	// A hold or Close that came after nextRun found no cancel to call.
	if r.held > 0 || isClosed(r.stop) {
		cancel()
	}
	r.mu.Unlock()
	result, err := r.spec.run(ctx, &j.doc, j.prev, j.rev, j.changed)
	r.mu.Lock()
	cancelled := ctx.Err() != nil
	close(r.idle)
	r.cancel, r.idle = nil, nil
	switch {
	case err == nil:
		r.ok, r.err = j.rev, nil
		if !r.spec.result {
			result = nil
		}
		r.answerWaiters(j.seq, waited{result: result})
		r.mu.Unlock()
		return false
	case cancelled, errors.Is(err, bolttable.ErrClosed) && r.spec.live.Opened() != j.product:
		r.due, r.hint = true, nil
		r.mu.Unlock()
		return false
	}
	r.err = err
	r.answerWaiters(j.seq, waited{pending: true})
	r.mu.Unlock()
	s.logger.Error("settingstore: the state derived from the settings did not commit, so it is retried",
		"store", s.c.name, "err", err)
	return true
}

// served answers the state of the open settings file, false while the
// handle is closed or its open's hook has not yet admitted calls: the
// handle's epoch is zero until then, and an open's epoch never is.
func (s *Store[D]) served() (*opened[D], bool) {
	o := s.state.Load()
	if o == nil || o.epoch != s.c.live.Epoch() {
		return nil, false
	}
	return o, true
}

// docTag is the document's revision bound to the open o read.
func (o *opened[D]) docTag() tag { return tag{open: openToken(o.epoch), rev: o.row.Revision} }

// tag answers the document's tag, the one a run records, or false while the
// handle is closed.
func (s *Store[D]) tag() (tag, bool) {
	o, ok := s.served()
	if !ok {
		return tag{}, false
	}
	return o.docTag(), true
}

// behind reports whether recorded, the tag product state was derived from,
// is not the document's tag; false while the handle is closed.
func (s *Store[D]) behind(recorded tag) bool {
	t, ok := s.tag()
	return ok && recorded != t
}

// Derived answers the last derive run's error, nil once a run commits, and
// nil for a store with no derived state.
func (s *Store[D]) Derived() error {
	r := s.runner
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// DerivePending reports whether no derive run has committed at the
// document's current tag in this process: a run due, running or failing,
// or the settings handle closed. A store with no derived state answers
// false.
func (s *Store[D]) DerivePending() bool {
	r := s.runner
	if r == nil {
		return false
	}
	t, open := s.tag()
	r.mu.Lock()
	defer r.mu.Unlock()
	return !open || r.ok != t || r.due || r.idle != nil || r.err != nil
}

// Close stops the derive runner, cancelling the run in flight, and waits
// for it to return until ctx ends, answering ctx's error then. No run is
// made after it, so every save waiting for one, and every later save,
// answers derive_pending at once. A store with no derived state answers nil
// at once.
func (s *Store[D]) Close(ctx context.Context) error {
	r := s.runner
	if r == nil {
		return nil
	}
	r.stopOnce.Do(func() { close(r.stop) })
	r.mu.Lock()
	if r.cancel != nil {
		r.cancel()
	}
	r.answerWaiters(math.MaxUint64, waited{pending: true})
	r.mu.Unlock()
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// isClosed reports whether ch is closed, without waiting.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// deriveOf is derived state whose run answers a result of type P; nil run
// is kept nil, which the config check refuses.
func deriveOf[D, P any](live *bolttable.Live, run func(ctx context.Context, doc, prev *D, rev tag, changed map[string]time.Time) (P, error), wait time.Duration) *deriveSpec[D] {
	spec := &deriveSpec[D]{live: live, wait: wait, result: reflect.TypeFor[P]() != reflect.TypeFor[struct{}]()}
	if run != nil {
		spec.run = func(ctx context.Context, doc, prev *D, rev tag, changed map[string]time.Time) (any, error) {
			return run(ctx, doc, prev, rev, changed)
		}
	}
	return spec
}
