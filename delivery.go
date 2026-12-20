package bolttable

import (
	"context"
	"strconv"
)

// hooks are an open's commit callbacks, from its Options.
type hooks struct {
	before   beforeCommitFunc
	onCommit func(ctx context.Context, c Change)
	onPanic  func(ctx context.Context, p CallbackPanic)
}

// delivery is one physical commit's callbacks in the open's commit-order
// chain: prev is closed once the delivery before it has finished, and
// done once this one has. A failure appends nothing: its delivery only
// waits for prev, and done is nil.
type delivery struct {
	db     *DB
	prev   <-chan struct{}
	done   chan struct{}
	then   func()      // answers the commit's calls, run once the delivery has finished
	answer error       // the commit's answer to its calls: nil, or an unknown commit's failure
	goexit *PanicError // the running callback's report when it called runtime.Goexit
	calls  []callback
}

// callback is one OnCommit or AfterCommit call of a delivery.
type callback struct {
	ctx  context.Context //nolint:containedctx // the item's delivery context, held until the callback runs
	fn   func(context.Context)
	hook CallbackHook
	rev  uint64
}

// waiting is the delivery of a failed call: it appends nothing and waits
// for the chain's last delivery. The caller holds the writer.
func (w *writer) waiting(db *DB) *delivery { return &delivery{db: db, prev: w.tail} }

// appendDelivery appends the delivery of runs, which committed (or rolled
// back with no write), to the chain: one item per run, in join order, the
// changes it reserved in revision order and then its AfterCommit
// functions, which carry the run's last revision. The caller holds the
// writer.
func (db *DB) appendDelivery(runs []*Tx) *delivery {
	d := &delivery{db: db, prev: db.writer.tail, done: make(chan struct{})}
	db.writer.tail = d.done
	for _, t := range runs {
		ctx := mark(context.WithoutCancel(t.run.caller), marker{open: &db.handle, path: db.path, kind: markDelivery})
		var rev uint64
		for _, c := range t.run.changes {
			rev = c.Rev
			if db.hooks.onCommit != nil {
				ch := *c
				ch.Epoch = db.epoch
				d.calls = append(d.calls, callback{ctx: ctx, hook: HookOnCommit, rev: rev, fn: func(ctx context.Context) { db.hooks.onCommit(ctx, ch) }})
			}
		}
		for _, fn := range t.run.after {
			d.calls = append(d.calls, callback{ctx: ctx, hook: HookAfterCommit, rev: rev, fn: fn})
		}
	}
	return d
}

// appendGap appends the delivery of runs, whose commit's outcome is
// unknown, to the chain: one gap change from the first revision they
// reserved through the last, under a context carrying only the delivery
// marker, and none of their AfterCommit functions; an empty delivery when
// they reserved none. The caller holds the writer.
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

// run runs the delivery on the committing goroutine once the delivery
// before it has finished, then marks it finished and answers its calls. A
// delivery a crash finds not yet started runs none of its calls.
func (d *delivery) run() {
	<-d.prev
	if d.db.crashed.Load() {
		d.calls = nil
	}
	if len(d.calls) > 0 {
		h := d.db.hold(HolderDelivery, labelOf(d.calls[0].ctx))
		defer d.db.leave(h)
	}
	d.runFrom(0, nil)
}

// runFrom runs the calls from k on, first reporting pending. Each call
// runs under its own recover; a call or an OnCallbackPanic that ends its
// goroutine through runtime.Goexit leaves the rest of the delivery to a
// library goroutine holding its own holder, so Close still waits for it.
func (d *delivery) runFrom(k int, pending *callbackReport) {
	resume, reporting, completed := k, false, false
	defer func() {
		if completed {
			return
		}
		var next *callbackReport
		if !reporting {
			c := d.calls[resume-1]
			next = &callbackReport{ctx: c.ctx, p: CallbackPanic{Hook: c.hook, Rev: c.rev, Label: labelOf(c.ctx), Panic: d.goexit}}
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
			d.db.report(&callbackReport{ctx: c.ctx, p: CallbackPanic{Hook: c.hook, Rev: c.rev, Label: labelOf(c.ctx), Panic: pe}})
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

// detach runs run, a part of d, on a library goroutine holding its own
// holder, so Close still waits for it.
func (d *delivery) detach(run func()) {
	h := d.db.hold(HolderDelivery, "delivery")
	go func() {
		defer d.db.leave(h)
		run()
	}()
}

// invoke runs one callback, answering its recovered panic; a Goexit
// records its report in d before the goroutine ends.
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

// callbackReport is a CallbackPanic with the delivery context it is
// reported under.
type callbackReport struct {
	ctx context.Context //nolint:containedctx // the panicking item's delivery context, handed to OnCallbackPanic
	p   CallbackPanic
}

// report sends r to OnCallbackPanic, or logs bolttable.callback.panicked
// when it is nil. A panic or Goexit in OnCallbackPanic itself is logged
// once as bolttable.panic_handler.panicked.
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
