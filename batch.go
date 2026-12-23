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

// Test hook invoked after the runner acquires the writer and fixes membership.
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
	runErr   error
	done     chan struct{}
	wait     <-chan struct{}
	fence    *fence // the fence the runner found, which the call answers under its own ctx
	panicked *PanicError
	solo     bool
	poisoned bool
}

func (m *batchCall) answer(err error) {
	m.err = err
	close(m.done)
}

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

// The timer can race the call that fills the group, so only a forming
// group can start a runner here.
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

// At groupStarted the runner owns the member slice. Withdrawal would race its use.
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

type runner struct {
	db      *DB
	phys    *physical
	current *batchCall
	pending []*batchCall // the members still in the run, in join order
	solo    []*batchCall // failed members, sent to run alone once the group ends
	held    bool
	// Set before delivery so runner cleanup cannot answer members twice.
	delivering bool
}

// Goexit bypasses both normal return and panic recovery, so its cleanup is deferred.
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

// Take the writer before claiming members so queued calls can withdraw.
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
		d, err := r.db.commit(p, false)
		r.release()
		r.handOver(d, p.answer(err))
		d.run()
	}
	r.release()
	r.sendSolo()
}

// Delivery answers pending members and unblocks solo runs even if a
// callback exits its goroutine.
func (r *runner) handOver(d *delivery, err error) {
	d.then = func() {
		r.answerPending(err)
		r.sendSolo()
	}
	r.delivering = true
}

// A canceled member that has not run can leave without rolling back
// the other members' writes.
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

// Recheck before commit because a later member can cancel one whose
// writes are already staged.
func cutoff(members []*batchCall) *batchCall {
	for _, m := range members {
		if m.ctx.Err() != nil {
			return m
		}
	}
	return nil
}

// A poisoned member whose context ends returns its poisoning error
// after any preceding delivery.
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

// A member may have observed another member's uncommitted writes, so
// its callback error cannot describe the store after a rollback panic.
var errRolledBack = fmt.Errorf("%w: the rollback after a failed member panicked", ErrCommit)

func (r *runner) rolledBack(failed *batchCall, pe *PanicError) {
	r.remove(failed)
	failed.answer(rolledAnswer(failed, pe))
	for _, m := range r.pending {
		m.answer(rolledAnswer(m, pe))
	}
	r.pending = nil
}

// After a rollback panic, cancellation masks errors from the discarded
// member run.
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

// Roll back any live transaction under the writer. Detach prepared
// delivery so waiters still get their results. Answer the exiting
// member directly so a solo retry cannot end its caller's goroutine.
func (r *runner) goexit(pe *PanicError) {
	// Deferred, so the members are answered even when the rollback ends
	// the goroutine.
	defer func() {
		r.release()
		if d := r.phys.handOff(); d != nil {
			r.handOver(d, r.phys.answer(r.phys.res.err))
			d.detach(d.run)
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
		r.phys.rollback()
	}
}

// Log a group callback panic because its solo run may succeed and hide it.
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
