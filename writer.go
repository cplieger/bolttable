package bolttable

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
)

// Update runs fn in a write transaction of its own and commits it. A ctx
// ending in the writer wait, or after fn and before the commit, rolls back
// and answers ctx.Err(); the commit never reads ctx. A poisoned Tx rolls back
// with the fault, fn's error matching it, or both joined. Else: fn's error,
// ErrCommit, ErrCommitUnknown, a fenced open's *WriteFenceError, or at once
// ErrClosed, ErrMisuse (a nil fn, a Batch member's ctx on another file) or
// ErrReentrant (a nesting its doc lists), all WriteOutcome's outcomes. A
// panicking engine rollback joins its *PanicError; a panic in fn propagates.
func (db *DB) Update(ctx context.Context, fn func(*Tx) error) error {
	c, err := db.admitWrite(ctx, "Update", fn)
	if err != nil {
		return err
	}
	defer db.leave(c)
	return db.update(ctx, fn, false)
}

// admitWrite admits a write named call, registering its holder.
func (db *DB) admitWrite(ctx context.Context, call string, fn func(*Tx) error) (*holder, error) {
	if fn == nil {
		return nil, fmt.Errorf("%w: a write of a nil function", ErrMisuse)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := db.refuseNested(ctx, call, true); err != nil {
		return nil, err
	}
	if db.pin.isReleased() {
		return nil, closedError(db.name)
	}
	if f := db.fenced(); f != nil {
		return nil, f.refuse(ctx)
	}
	kind := HolderUpdate
	if call == "Batch" {
		kind = HolderBatch
	}
	c, ok := db.admit(ctx, kind, db.pin)
	if !ok {
		return nil, closedError(db.name)
	}
	return c, nil
}

// writer is an open's writer lock, its forming Batch group and the open's
// logger. No code takes the group mutex and then the writer: the runner
// takes the group mutex only while it holds the writer.
type writer struct {
	lock    chan struct{}   // capacity one: a cancellable mutex held across each physical commit
	tail    <-chan struct{} // closed once the chain's last delivery has finished; written under the writer
	forming *group
	logger  *slog.Logger
	last    lastStamp
	groupMu sync.Mutex
}

func newWriter(l *slog.Logger) writer {
	done := make(chan struct{})
	close(done)
	return writer{lock: make(chan struct{}, 1), tail: done, logger: l}
}

// acquire waits for the writer until ctx ends.
func (w *writer) acquire(ctx context.Context) error {
	select {
	case w.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// acquireUntil waits for the writer until stop or fenced closes,
// answering whether it took it.
func (w *writer) acquireUntil(stop, fenced <-chan struct{}) bool {
	select {
	case w.lock <- struct{}{}:
		return true
	case <-stop:
	case <-fenced:
	}
	return false
}

func (w *writer) release() { <-w.lock }

// update runs fn in one write transaction in the caller's goroutine: an
// Update, or a Batch member's solo run, whose Tx context carries the
// batch flag. Its clean-ups are deferred, so a panic or Goexit in fn, in a
// rollback or in the commit step runs them in this order: the transaction
// rolled back and a rollback's panic joined into the answer, the writer
// released, then the delivery the commit step prepared and the call did
// not take run on a library goroutine.
func (db *DB) update(ctx context.Context, fn func(*Tx) error, batch bool) (err error) {
	err = db.writer.acquire(ctx)
	if err != nil {
		return err
	}
	var p *physical
	defer func() {
		if d := p.handOff(); d != nil {
			d.detach(d.run)
		}
	}()
	held := true
	defer func() {
		if held {
			db.writer.release()
		}
	}()
	defer func() {
		if p != nil {
			p.rollback()
			err = p.answer(err)
		}
	}()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if f := db.fenced(); f != nil {
		held = false
		db.writer.release()
		return f.refuse(ctx)
	}
	p, err = db.beginWrite()
	if err != nil {
		return err
	}
	if err = db.runUpdate(ctx, p, fn, batch); err != nil {
		d := db.writer.waiting(db)
		p.rollback()
		held = false
		db.writer.release()
		d.run()
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	d, err := db.commit(p, false)
	held = false
	db.writer.release()
	d.run()
	return err
}

// runUpdate runs fn in a Tx over p, ends the Tx, then runs its finish
// step and the commit fault, so a call a leaked goroutine still had in
// progress has finished, its fault and subjects part of the run; a run
// that succeeded joins p's runs.
func (db *DB) runUpdate(ctx context.Context, p *physical, fn func(*Tx) error, batch bool) error {
	t := db.newRun(ctx, p, batch)
	defer t.read.end()
	err := fn(t)
	t.read.end()
	if err == nil && t.fault == nil && ctx.Err() == nil {
		err = db.finishRun(ctx, t)
	}
	if err = t.answer(err); err == nil {
		p.runs = append(p.runs, t)
	}
	return err
}

// finishRun is a run's finish step, then Faults.Commit asked with the
// call's ctx: its error fails the run as ErrCommit, a storage failure of
// the open's write health.
func (db *DB) finishRun(ctx context.Context, t *Tx) error {
	if err := t.finish(db.hooks.before); err != nil {
		return err
	}
	if err := t.clearAcknowledged(); err != nil {
		return err
	}
	if db.ws.faults.Commit == nil {
		return nil
	}
	if ferr := db.ws.faults.Commit(ctx); ferr != nil {
		err := fmt.Errorf("%w: a commit fault: %w", ErrCommit, ferr)
		db.ws.health.failed(err)
		return err
	}
	return nil
}

// newRun is a run's Tx over p for the call whose context is ctx. The
// run's delivery context and label are read from ctx here, before fn
// runs, so the commit step and the delivery never call into ctx.
func (db *DB) newRun(ctx context.Context, p *physical, batch bool) *Tx {
	t := newTx(mark(ctx, marker{open: &db.handle, path: db.path, batch: batch}), p, db.schema)
	t.read.epoch, t.read.fp = db.epoch, db.fp
	t.run.delivery = mark(context.WithoutCancel(ctx), marker{open: &db.handle, path: db.path, kind: markDelivery})
	t.run.label, t.run.removals = labelOf(ctx), db.hooks.before != nil
	t.read.damage = db.damage
	t.read.data = db.data
	return t
}
