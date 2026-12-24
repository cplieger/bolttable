package bolttable

import (
	"context"
)

// delivery is one physical commit's callbacks in the open's commit-order
// chain: prev is closed once the delivery before it has finished, and
// done once this one has. A failure appends nothing: its delivery only
// waits for prev, and done is nil.
type delivery struct {
	db    *DB
	prev  <-chan struct{}
	done  chan struct{}
	then  func() // answers the commit's calls, run once the delivery has finished
	calls []callback
}

// callback is one OnCommit or AfterCommit call of a delivery.
type callback struct {
	ctx  context.Context //nolint:containedctx // the item's delivery context, held until the callback runs
	fn   func(context.Context)
	hook string // OnCommit or AfterCommit, for the log
}

// waiting is the delivery of a failed call: it appends nothing and waits
// for the chain's last delivery. The caller holds the writer.
func (w *writer) waiting(db *DB) *delivery { return &delivery{db: db, prev: w.tail} }

// appendDelivery appends the delivery of runs, which committed (or rolled
// back with no write), to the chain: per run, in join order, its
// changes and then its AfterCommit functions. The caller holds the
// writer.
func (db *DB) appendDelivery(runs []*Tx) *delivery {
	d := &delivery{db: db, prev: db.writer.tail, done: make(chan struct{})}
	db.writer.tail = d.done
	for _, t := range runs {
		ctx := mark(context.WithoutCancel(t.run.caller), marker{open: &db.handle, path: db.path, kind: markDelivery})
		if changes := t.run.changes; len(changes) > 0 && db.onCommit != nil {
			d.calls = append(d.calls, callback{ctx: ctx, hook: "OnCommit", fn: func(ctx context.Context) { db.onCommit(ctx, changes) }})
		}
		for _, fn := range t.run.after {
			d.calls = append(d.calls, callback{ctx: ctx, hook: "AfterCommit", fn: fn})
		}
	}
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
		h := d.db.hold(holdDelivery)
		defer d.db.leave(h)
	}
	d.runFrom(0)
}

// runFrom runs the calls from k on. Each runs under its own recover, and a
// panic is logged: the commit stands. A call that ends its goroutine through
// runtime.Goexit leaves the rest to a library goroutine with a holder of its
// own, so Close still waits for it.
func (d *delivery) runFrom(k int) {
	next, completed := k, false
	defer func() {
		if completed {
			return
		}
		eventCallbackPanicked.log(d.db.writer.logger, "code", d.calls[next-1].hook, "trace", recoveredPanic(goexit{}).Trace)
		h := d.db.hold(holdDelivery)
		go func() {
			defer d.db.leave(h)
			d.runFrom(next)
		}()
	}()
	for next < len(d.calls) {
		c := d.calls[next]
		next++
		if pe := catch(func() { c.fn(c.ctx) }); pe != nil {
			eventCallbackPanicked.log(d.db.writer.logger, "code", c.hook, "trace", pe.Trace)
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
