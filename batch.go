package bolttable

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Batch is Update with concurrent calls grouped into one physical commit,
// run at 1,000 calls or 10 ms after the first joined. fn may run again on a
// fresh Tx; only the committed run's effects stay. A member whose fn fails,
// panics or poisons its Tx leaves the group and runs alone; one whose ctx
// ends first answers ctx.Err(), unless its run was poisoned. A commit
// failure is never rerun, nor an attempt whose rollback after a failed
// member panicked: each member answers ErrCommit (with its fn's panic, if
// any), ctx.Err() or its Goexit's *PanicError, joined with that panic.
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

// runnerHook, nil outside tests, is called once each runner holds the
// writer and its group's members.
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
	panicked *PanicError     // its fn's panic in its last run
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
// transaction, reruns the rest after a failure and commits once. A panic
// in the runner goes on; its deferred clean-up handles a Goexit, which
// leaves the body neither returned nor panicked.
func (db *DB) run(g *group, c *holder) {
	r := &runner{db: db}
	ended := false
	defer db.leave(c)
	defer func() {
		if !ended && !r.delivering {
			r.goexit(recoveredPanic(Goexit{}))
		}
	}()
	pe := catch(func() { r.start(g) })
	ended = true
	if pe != nil {
		panic(pe.Value)
	}
}

func (r *runner) start(g *group) {
	db := r.db
	db.writer.lock <- struct{}{}
	r.held = true
	db.writer.groupMu.Lock()
	g.state = groupStarted
	r.pending = g.members
	db.writer.groupMu.Unlock()
	if runnerHook != nil {
		runnerHook()
	}
	if f := db.fenced(); f != nil {
		r.release()
		for _, m := range r.pending {
			m.fence = f
			m.answer(f.err)
		}
		r.pending = nil
		return
	}
	r.dropEnded()
	r.runAll()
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
			if p.rolled != nil {
				r.rolledBack(failed, p.rolled)
				break
			}
			r.fail(failed)
			continue
		}
		d, err := r.db.commit(p)
		r.release()
		r.handOver(d, p.answer(err))
		d.run()
	}
	r.release()
	r.sendSolo()
}

// handOver makes d answer the pending members err once it has run, then
// send the failed ones to run alone; from here on d's delivery answers
// them, even when a callback ends the runner's goroutine.
func (r *runner) handOver(d *delivery, err error) {
	d.then = func() {
		r.answerPending(err)
		r.sendSolo()
	}
	r.delivering = true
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

// errRolledBack answers the members of an attempt whose rollback after a
// failed member panicked: their group run read staged writes of members
// that never committed, so no member's own error answers for the store.
var errRolledBack = fmt.Errorf("%w: the rollback after a failed member panicked", ErrCommit)

// rolledBack ends an attempt whose rollback after failed panicked with pe.
func (r *runner) rolledBack(failed *batchCall, pe *PanicError) {
	r.remove(failed)
	failed.answer(rolledAnswer(failed, pe))
	for _, m := range r.pending {
		m.answer(rolledAnswer(m, pe))
	}
	r.pending = nil
}

// rolledAnswer is m's answer after its attempt's rollback panicked with
// pe. An ended ctx answers first, poisoned or not, so no poisoning answer
// carries an error of the group run.
func rolledAnswer(m *batchCall, pe *PanicError) error {
	switch {
	case m.ctx.Err() != nil:
		return errors.Join(m.ctx.Err(), pe)
	case m.panicked != nil:
		return errors.Join(errRolledBack, m.panicked, pe)
	}
	return errors.Join(errRolledBack, pe)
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

// goexit is the runner's clean-up when its goroutine ends through
// runtime.Goexit before the group's delivery runs. A commit the step
// decided (DB.cleanUp) answers the members through its delivery, on a
// library goroutine. Otherwise a member's fn ended it: that member
// answers pe and gets no solo run, and every other waiting member runs
// alone; a rollback panic joins pe and answers the others as
// rolledBack's do.
func (r *runner) goexit(pe *PanicError) {
	var owed *delivery
	// Deferred, so the members are answered even when the rollback itself
	// ends the goroutine.
	defer func() {
		r.release()
		if owed != nil {
			r.handOver(owed, r.phys.answer(owed.answer))
			owed.detach(owed.run)
			return
		}
		var rolled *PanicError
		if r.phys != nil {
			rolled = r.phys.rolled
		}
		for _, m := range r.pending {
			switch {
			case m == r.current && rolled != nil:
				m.answer(errors.Join(pe, rolled))
			case m == r.current:
				m.answer(pe)
			case rolled != nil:
				m.answer(rolledAnswer(m, rolled))
			default:
				r.solo = append(r.solo, m)
			}
		}
		r.pending = nil
		r.sendSolo()
	}()
	if r.phys != nil {
		owed = r.db.cleanUp(r.phys)
	}
}

// runMember runs m's fn in its own Tx over the group's transaction and
// reports whether it failed. A panic is a failure, logged once since the
// member's solo run may succeed and hide it, and repeated by that run in
// its caller's goroutine, or kept for rolledAnswer when the attempt's
// rollback panics; a Goexit passes on to the runner's clean-up.
func (r *runner) runMember(m *batchCall) bool {
	t := r.db.newRun(m.ctx, r.phys, true)
	defer t.read.end()
	var err error
	if pe := catch(func() {
		err = m.fn(t)
		t.read.end()
		if err == nil && t.fault == nil && m.ctx.Err() == nil {
			err = r.db.finishRun(m.ctx, t)
		}
		err = t.answer(err)
	}); pe != nil {
		eventCallbackPanicked.log(r.db.writer.logger, "batch", "0", labelOf(m.ctx), pe.Trace)
		m.panicked = pe
		return true
	}
	m.poisoned, m.runErr = t.fault != nil, err
	if err == nil {
		r.phys.runs = append(r.phys.runs, t)
	}
	return err != nil
}
