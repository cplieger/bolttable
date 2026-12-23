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

// When both locks are needed, take the writer before groupMu. Reversing
// the order can deadlock a group runner holding the writer.
type writer struct {
	lock    chan struct{}   // A channel lets a queued writer cancel its wait.
	tail    <-chan struct{} // Closed after the last delivery's callbacks. Set under the writer.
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

func (w *writer) acquire(ctx context.Context) error {
	select {
	case w.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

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

// Keep rollback before writer release and delivery after release.
// Separate defers preserve that order even if rollback ends the
// goroutine, so pending callbacks can still run.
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

// End the Tx before finishing the run so in-flight calls can record
// their faults and change subjects before the commit decision.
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

// Inject failure after the run's writes so tests can cover rollback
// and write health without entering the engine commit.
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

// Build the delivery context and cache the label before fn so the
// commit step can use them without calling methods on the caller's ctx.
func (db *DB) newRun(ctx context.Context, p *physical, batch bool) *Tx {
	t := newTx(mark(ctx, marker{open: &db.handle, path: db.path, batch: batch}), p, db.schema)
	t.read.epoch, t.read.fp = db.epoch, db.fp
	t.run.delivery = mark(context.WithoutCancel(ctx), marker{open: &db.handle, path: db.path, kind: markDelivery})
	t.run.label, t.run.removals = labelOf(ctx), db.hooks.before != nil
	t.read.damage = db.damage
	t.read.data = db.data
	return t
}
