package bolttable

import (
	"context"
	"strconv"
)

type hooks struct {
	before   beforeCommitFunc
	onCommit func(ctx context.Context, c Change)
	onPanic  func(ctx context.Context, p CallbackPanic)
}

// A delivery waits on prev before running callbacks and closes done to
// release its successor. A wait-only delivery has no done channel and
// leaves the chain intact.
type delivery struct {
	db     *DB
	prev   <-chan struct{}
	done   chan struct{}
	then   func() // answers the commit's calls, run once the delivery has finished
	goexit *PanicError
	calls  []callback
}

type callback struct {
	ctx   context.Context //nolint:containedctx // the item's delivery context, held until the callback runs
	fn    func(context.Context)
	hook  CallbackHook
	label string
	rev   uint64
}

// waiting requires the writer so a failed call waits only for earlier
// deliveries.
func (w *writer) waiting(db *DB) *delivery { return &delivery{db: db, prev: w.tail} }

// appendDelivery requires the writer to preserve commit order.
// Within a delivery, runs stay in join order and each run's changes
// arrive in revision order before its AfterCommit callbacks.
func (db *DB) appendDelivery(runs []*Tx) *delivery {
	d := &delivery{db: db, prev: db.writer.tail, done: make(chan struct{})}
	db.writer.tail = d.done
	for _, t := range runs {
		ctx, label := t.run.delivery, t.run.label
		var rev uint64
		for _, c := range t.run.changes {
			rev = c.Rev
			if db.hooks.onCommit != nil {
				ch := *c
				ch.Epoch = db.epoch
				d.calls = append(d.calls, callback{ctx: ctx, hook: HookOnCommit, label: label, rev: rev, fn: func(ctx context.Context) { db.hooks.onCommit(ctx, ch) }})
			}
		}
		for _, fn := range t.run.after {
			d.calls = append(d.calls, callback{ctx: ctx, hook: HookAfterCommit, label: label, rev: rev, fn: fn})
		}
	}
	return d
}

// appendGap requires the writer to preserve commit order. An unknown
// outcome can deliver one gap under a fresh context marked for delivery.
// The gap replaces the runs' commit and AfterCommit callbacks.
func (db *DB) appendGap(runs []*Tx) *delivery {
	d := &delivery{db: db, prev: db.writer.tail, done: make(chan struct{})}
	db.writer.tail = d.done
	var first, last uint64
	for _, t := range runs {
		for _, c := range t.run.changes {
			if first == 0 {
				first = c.Rev
			}
			last = c.Rev
		}
	}
	if first == 0 || db.hooks.onCommit == nil {
		return d
	}
	c := Change{Rev: first, Reserved: &Reserved{Kind: ReservedGap, Through: last}, Epoch: db.epoch}
	ctx := mark(context.Background(), marker{open: &db.handle, path: db.path, kind: markDelivery})
	d.calls = append(d.calls, callback{ctx: ctx, hook: HookOnCommit, rev: first, fn: func(ctx context.Context) { db.hooks.onCommit(ctx, c) }})
	return d
}

// Check for a crash after the wait so a delivery queued behind its
// predecessor can be skipped before its first callback.
func (d *delivery) run() {
	<-d.prev
	if d.db.crashed.Load() {
		d.calls = nil
	}
	if len(d.calls) > 0 {
		h := d.db.hold(HolderDelivery, d.calls[0].label)
		defer d.db.leave(h)
	}
	d.runFrom(0, nil)
}

// runFrom continues delivery on a new goroutine after a callback or
// panic handler calls runtime.Goexit, so the chain can still advance.
func (d *delivery) runFrom(k int, pending *callbackReport) {
	resume, reporting, completed := k, false, false
	defer func() {
		if completed {
			return
		}
		var next *callbackReport
		if !reporting {
			c := d.calls[resume-1]
			next = &callbackReport{ctx: c.ctx, p: CallbackPanic{Hook: c.hook, Rev: c.rev, Label: c.label, Panic: d.goexit}}
		}
		d.detach(func() { d.runFrom(resume, next) })
	}()
	if pending != nil {
		reporting = true
		d.db.report(pending)
		reporting = false
	}
	for i := k; i < len(d.calls); i++ {
		resume = i + 1
		c := d.calls[i]
		if pe := d.invoke(c); pe != nil {
			reporting = true
			d.db.report(&callbackReport{ctx: c.ctx, p: CallbackPanic{Hook: c.hook, Rev: c.rev, Label: c.label, Panic: pe}})
			reporting = false
		}
	}
	completed = true
	if d.done != nil {
		close(d.done)
	}
	if d.then != nil {
		d.then()
	}
}

// Acquire the delivery holder before starting the goroutine so Close
// waits for the detached delivery through the handoff.
func (d *delivery) detach(run func()) {
	h := d.db.hold(HolderDelivery, "delivery")
	go func() {
		defer d.db.leave(h)
		run()
	}()
}

// Record Goexit before unwinding to runFrom so the resumed delivery can
// report the callback that ended its goroutine.
func (d *delivery) invoke(c callback) *PanicError {
	returned := false
	defer func() {
		if !returned {
			d.goexit = recoveredPanic(Goexit{})
		}
	}()
	pe := catch(func() { c.fn(c.ctx) })
	returned = true
	return pe
}

type callbackReport struct {
	ctx context.Context //nolint:containedctx // the panicking item's delivery context, handed to OnCallbackPanic
	p   CallbackPanic
}

// Log a panic-handler failure directly to avoid re-entering the same
// handler while reporting it.
func (db *DB) report(r *callbackReport) {
	rev := strconv.FormatUint(r.p.Rev, 10)
	if db.hooks.onPanic == nil {
		eventCallbackPanicked.log(db.writer.logger, string(r.p.Hook), rev, r.p.Label, r.p.Panic.Trace)
		return
	}
	returned := false
	defer func() {
		if !returned {
			eventPanicHandlerPanicked.log(db.writer.logger, string(r.p.Hook), rev, r.p.Label, recoveredPanic(Goexit{}).Trace)
		}
	}()
	pe := catch(func() { db.hooks.onPanic(r.ctx, r.p) })
	returned = true
	if pe != nil {
		eventPanicHandlerPanicked.log(db.writer.logger, string(r.p.Hook), rev, r.p.Label, pe.Trace)
	}
}
