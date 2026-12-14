package bolttable

import (
	"context"
	"slices"
	"time"
)

// Batch is Update with concurrent calls grouped into one physical commit,
// run at 1,000 calls or 10 ms after the first joined. fn may run more than
// once, each run on a fresh Tx, and only the committed run's effects stay:
// a member whose fn fails, panics or poisons its Tx leaves the group, the
// rest run again, and it then runs alone as an Update. A commit failure is
// never rerun. A ctx that ends before the commit stores nothing and
// answers ctx.Err() with no solo run, unless its run was poisoned. Its
// answers are Update's.
func (db *DB) Batch(ctx context.Context, fn func(*Tx) error) error {
	c, err := db.admitWrite(ctx, "Batch", fn)
	if err != nil {
		return err
	}
	defer db.leave(c)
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
	if m.fence != nil {
		return m.fence.refuse(ctx)
	}
	if m.solo {
		if f := db.fenced(); f != nil {
			return f.refuse(ctx)
		}
		return db.update(ctx, fn, true)
	}
	if m.wait != nil {
		<-m.wait
	}
	return m.err
}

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
	ctx      context.Context
	fn       func(*Tx) error
	err      error
	runErr   error // the last run's answer when it was poisoned
	done     chan struct{}
	wait     <-chan struct{} // the delivery a poisoning answer returns after, nil for none
	fence    *fence          // the fence the runner found, which the call answers under its own ctx
	solo     bool
	poisoned bool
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
	go db.run(g, db.hold(HolderMaintenance, "batch group"))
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
	// delivering is set once the group's delivery runs: a Goexit from then
	// on is a callback's, whose delivery answers the members.
	delivering bool
}

// run is a group's runner: with the writer held it fixes the members,
// answers each the fence on a fenced open, runs them in one engine
// transaction, reruns the rest after a failure and
// commits once. Its one deferred clean-up tells a Goexit from a member's
// fn, which recover cannot see, by the completion flag.
func (db *DB) run(g *group, c *holder) {
	r := &runner{db: db}
	completed := false
	defer func() {
		if !completed {
			if v := recover(); v != nil {
				panic(v)
			}
			if !r.delivering {
				r.goexit(recoveredPanic(Goexit{}))
			}
		}
		db.leave(c)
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
	if f := db.fenced(); f != nil {
		r.release()
		for _, m := range r.pending {
			m.fence = f
			m.answer(f.err)
		}
		r.pending = nil
		completed = true
		return
	}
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
		d, err := r.db.commit(p)
		r.release()
		d.then = func() {
			r.answerPending(err)
			r.sendSolo()
		}
		r.delivering = true
		d.run()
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
		failed := r.runMember(m)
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

// fail removes a failed member: one whose ctx ended answers at once, its
// run's poisoning answer when it was poisoned, else ctx.Err(); any other
// runs alone once the group has ended.
func (r *runner) fail(m *batchCall) {
	r.remove(m)
	if err := m.ctx.Err(); err != nil {
		if m.poisoned {
			err, m.wait = m.runErr, r.db.writer.tail
		}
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

// runMember runs m's fn in its own Tx over the group's transaction and
// reports whether it failed. A panic is a failure, logged once since the
// member's solo run may succeed and hide it, and repeated by that run in
// its caller's goroutine; a Goexit passes on to the runner's clean-up.
func (r *runner) runMember(m *batchCall) (failed bool) {
	t := r.db.newRun(m.ctx, r.phys, true)
	defer t.read.end()
	returned := false
	defer func() {
		if returned {
			return
		}
		if v := recover(); v != nil {
			eventCallbackPanicked.log(r.db.writer.logger, "batch", "0", labelOf(m.ctx), recoveredPanic(v).Trace)
			failed = true
		}
	}()
	err := m.fn(t)
	t.read.end()
	if err == nil && t.fault == nil && m.ctx.Err() == nil {
		err = r.db.finishRun(m.ctx, t)
	}
	err = t.answer(err)
	returned = true
	m.poisoned, m.runErr = t.fault != nil, err
	if err == nil {
		r.phys.runs = append(r.phys.runs, t)
	}
	return err != nil
}
