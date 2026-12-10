package bolttable

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Update runs fn in a write transaction of its own and commits it. It
// waits for the writer; a ctx that ends while it waits, or after fn and
// before the commit, rolls back and answers ctx.Err(); the commit itself
// never reads ctx. It returns fn's error as is, an error wrapping
// ErrCommit or ErrCommitUnknown, ErrClosed or ErrMisuse (a nil fn); each
// is one of WriteOutcome's four outcomes. ctx.Err(), ErrClosed and
// ErrMisuse are answered at once. A panic in fn rolls back and reaches
// the caller.
func (db *DB) Update(ctx context.Context, fn func(*Tx) error) error {
	if err := db.admitWrite(ctx, fn); err != nil {
		return err
	}
	defer db.leave()
	return db.update(ctx, fn)
}

// Batch is Update with concurrent Batch calls grouped into one physical
// commit: a group runs when it holds 1,000 calls, or 10 ms after its first
// call joined, whichever comes first. fn may run more than once: a member
// that fails is rerun alone, as an Update. A call whose ctx ends before its
// group runs leaves the group and answers ctx.Err(), storing nothing. Its
// answers are Update's, each one of WriteOutcome's four outcomes.
func (db *DB) Batch(ctx context.Context, fn func(*Tx) error) error {
	if err := db.admitWrite(ctx, fn); err != nil {
		return err
	}
	defer db.leave()
	m := &batchCall{ctx: ctx, fn: fn, done: make(chan struct{})}
	g := db.join(m)
	select {
	case <-m.done:
	case <-ctx.Done():
		if db.withdraw(g, m) {
			return ctx.Err()
		}
		<-m.done
	}
	if m.solo {
		return db.update(ctx, fn)
	}
	return m.err
}

func (db *DB) admitWrite(ctx context.Context, fn func(*Tx) error) error {
	if fn == nil {
		return fmt.Errorf("%w: a write of a nil function", ErrMisuse)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !db.admit() {
		return closedError(db.name)
	}
	return nil
}

// writer is an open's writer lock and its forming Batch group. No code
// takes the group mutex and then the writer: the runner takes the group
// mutex only while it holds the writer.
type writer struct {
	lock    chan struct{} // capacity one: a cancellable mutex held across each physical commit
	forming *group
	groupMu sync.Mutex
}

func newWriter() writer { return writer{lock: make(chan struct{}, 1)} }

// acquire waits for the writer until ctx ends.
func (w *writer) acquire(ctx context.Context) error {
	select {
	case w.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *writer) release() { <-w.lock }

// The group bounds: bbolt's DefaultMaxBatchSize and DefaultMaxBatchDelay,
// constants of the library that only TestBatchGroupBounds lowers.
var (
	batchSize  = 1000
	batchDelay = 10 * time.Millisecond
)

// runnerHook, nil outside tests, is called as each runner starts.
var runnerHook func()

type groupState int

const (
	groupForming groupState = iota
	groupDue
	groupStarted
)

// group is one Batch group; the group mutex guards its state and members.
type group struct {
	timer   *time.Timer
	members []*batchCall
	state   groupState
}

// batchCall is one Batch call in a group, answered by closing done; solo
// sends it to run alone in its caller's goroutine.
type batchCall struct {
	ctx  context.Context
	fn   func(*Tx) error
	err  error
	done chan struct{}
	solo bool
}

func (m *batchCall) answer(err error) {
	m.err = err
	close(m.done)
}

// join adds m to the forming group, starting one when none forms, and
// makes a full group due.
func (db *DB) join(m *batchCall) *group {
	w := &db.writer
	w.groupMu.Lock()
	defer w.groupMu.Unlock()
	g := w.forming
	if g == nil {
		g = &group{}
		w.forming = g
		g.timer = time.AfterFunc(batchDelay, func() { db.due(g) })
	}
	g.members = append(g.members, m)
	if len(g.members) >= batchSize {
		g.timer.Stop()
		db.dueLocked(g)
	}
	return g
}

// due is the group timer's transition; a group a filling call made due
// first is left alone.
func (db *DB) due(g *group) {
	db.writer.groupMu.Lock()
	defer db.writer.groupMu.Unlock()
	if g.state == groupForming {
		db.dueLocked(g)
	}
}

func (db *DB) dueLocked(g *group) {
	g.state = groupDue
	if db.writer.forming == g {
		db.writer.forming = nil
	}
	db.hold()
	go db.run(g)
}

// withdraw removes m from g unless g's runner has started it; a forming
// group left empty ends.
func (db *DB) withdraw(g *group, m *batchCall) bool {
	w := &db.writer
	w.groupMu.Lock()
	defer w.groupMu.Unlock()
	if g.state == groupStarted {
		return false
	}
	g.members = slices.DeleteFunc(g.members, func(x *batchCall) bool { return x == m })
	if len(g.members) == 0 && g.state == groupForming {
		g.timer.Stop()
		w.forming = nil
	}
	return true
}

// runner is one group's run, kept where its clean-up can read it.
type runner struct {
	db      *DB
	phys    *physical
	current *batchCall   // the member whose fn is running
	pending []*batchCall // the members still in the run, in join order
	solo    []*batchCall // failed members, sent to run alone once the group ends
	held    bool
}

// run is a group's runner: with the writer held it fixes the members, runs
// them in one engine transaction, reruns the rest after a failure and
// commits once. Its one deferred clean-up tells a Goexit from a member's
// fn, which recover cannot see, by the completion flag.
func (db *DB) run(g *group) {
	r := &runner{db: db}
	completed := false
	defer func() {
		if !completed {
			if v := recover(); v != nil {
				panic(v)
			}
			r.goexit(recoveredPanic(Goexit{}))
		}
		db.leave()
	}()
	if runnerHook != nil {
		runnerHook()
	}
	db.writer.lock <- struct{}{}
	r.held = true
	db.writer.groupMu.Lock()
	g.state = groupStarted
	r.pending = g.members
	db.writer.groupMu.Unlock()
	r.dropEnded()
	r.runAll()
	completed = true
}

// dropEnded answers each member whose ctx has ended.
func (r *runner) dropEnded() {
	r.pending = slices.DeleteFunc(r.pending, func(m *batchCall) bool {
		if err := m.ctx.Err(); err != nil {
			m.answer(err)
			return true
		}
		return false
	})
}

func (r *runner) runAll() {
	for len(r.pending) > 0 {
		p, err := r.db.beginWrite()
		if err != nil {
			r.release()
			r.answerPending(err)
			break
		}
		r.phys = p
		failed := r.runMembers()
		if failed == nil {
			failed = cutoff(r.pending)
		}
		if failed != nil {
			p.rollback()
			r.fail(failed)
			continue
		}
		err = r.db.commit(p)
		r.release()
		r.answerPending(err)
	}
	r.release()
	r.sendSolo()
}

// runMembers runs each pending member's fn over r.phys in join order and
// answers the first that failed, nil when every run succeeded. A member
// whose ctx ended before its fn runs leaves without a rollback.
func (r *runner) runMembers() *batchCall {
	for _, m := range slices.Clone(r.pending) {
		if err := m.ctx.Err(); err != nil {
			r.remove(m)
			m.answer(err)
			continue
		}
		r.current = m
		failed := runMember(r.phys, r.db.schema, m.fn)
		r.current = nil
		if failed {
			return m
		}
	}
	return nil
}

// cutoff is the cancellation cutoff: the first member whose ctx has ended
// once every run succeeded.
func cutoff(members []*batchCall) *batchCall {
	for _, m := range members {
		if m.ctx.Err() != nil {
			return m
		}
	}
	return nil
}

// fail removes a failed member: one whose ctx ended answers ctx.Err() at
// once, any other runs alone once the group has ended.
func (r *runner) fail(m *batchCall) {
	r.remove(m)
	if err := m.ctx.Err(); err != nil {
		m.answer(err)
		return
	}
	r.solo = append(r.solo, m)
}

func (r *runner) remove(m *batchCall) {
	r.pending = slices.DeleteFunc(r.pending, func(x *batchCall) bool { return x == m })
}

func (r *runner) answerPending(err error) {
	for _, m := range r.pending {
		m.answer(err)
	}
	r.pending = nil
}

func (r *runner) release() {
	if r.held {
		r.held = false
		r.db.writer.release()
	}
}

func (r *runner) sendSolo() {
	for _, m := range r.solo {
		m.solo = true
		close(m.done)
	}
	r.solo = nil
}

// goexit is the runner's clean-up when a member's fn ended the runner's
// goroutine through runtime.Goexit: the leaving member answers pe and
// gets no solo run, and every other waiting member runs alone.
func (r *runner) goexit(pe *PanicError) {
	if r.phys != nil {
		r.phys.rollback()
	}
	r.release()
	for _, m := range r.pending {
		if m == r.current {
			m.answer(pe)
			continue
		}
		r.solo = append(r.solo, m)
	}
	r.pending = nil
	r.sendSolo()
}

// runMember runs fn in its own Tx over p and reports whether it failed. A
// panic is a failure, since the member's solo run repeats it in its
// caller's goroutine; a Goexit passes on to the runner's clean-up.
func runMember(p *physical, s *Schema, fn func(*Tx) error) (failed bool) {
	t := newTx(p, s)
	defer t.read.end()
	returned := false
	defer func() {
		if !returned && recover() != nil {
			failed = true
		}
	}()
	err := fn(t)
	returned = true
	return err != nil
}

// update runs fn in one write transaction in the caller's goroutine: an
// Update, or a Batch member's solo run. Its deferred clean-up rolls back
// and releases the writer on every path, a panic or Goexit in fn included.
func (db *DB) update(ctx context.Context, fn func(*Tx) error) error {
	if err := db.writer.acquire(ctx); err != nil {
		return err
	}
	held := true
	var p *physical
	defer func() {
		if p != nil {
			p.rollback()
		}
		if held {
			db.writer.release()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := db.beginWrite()
	if err != nil {
		return err
	}
	err = runUpdate(p, db.schema, fn)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return err
	}
	err = db.commit(p)
	held = false
	db.writer.release()
	return err
}

func runUpdate(p *physical, s *Schema, fn func(*Tx) error) error {
	t := newTx(p, s)
	defer t.read.end()
	return fn(t)
}
