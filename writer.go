package bolttable

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
)

// Update runs fn in a write transaction of its own and commits it. A ctx
// that ends while it waits for the writer, or after fn and before the
// commit, rolls back and answers ctx.Err(); the commit never reads ctx. A
// poisoned Tx rolls back, answering the fault, fn's error matching it, or
// both joined. Else: fn's error, ErrCommit or ErrCommitUnknown, or at once
// ErrClosed, ErrMisuse (a nil fn, a Batch member's ctx on another file) or
// ErrReentrant (a ctx of this open's transaction), all WriteOutcome's four
// outcomes. A panic in fn rolls back and reaches the caller.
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
	c, ok := db.admit(ctx)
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

func (w *writer) release() { <-w.lock }

// update runs fn in one write transaction in the caller's goroutine: an
// Update, or a Batch member's solo run, whose Tx context carries the
// batch flag. Its deferred clean-up rolls back and releases the writer on
// every path, a panic or Goexit in fn included.
func (db *DB) update(ctx context.Context, fn func(*Tx) error, batch bool) error {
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
	d, err := db.commit(p)
	held = false
	db.writer.release()
	d.run()
	return err
}

// runUpdate runs fn and its finish step in a Tx over p and answers once
// the Tx has ended, so a fault from a call a leaked goroutine still had
// in progress is part of the answer; a run that succeeded joins p's runs.
func (db *DB) runUpdate(ctx context.Context, p *physical, fn func(*Tx) error, batch bool) error {
	t := db.newRun(ctx, p, batch)
	defer t.read.end()
	err := fn(t)
	if err == nil && t.fault == nil && ctx.Err() == nil {
		err = t.finish(db.hooks.before)
	}
	t.read.end()
	if err = t.answer(err); err == nil {
		p.runs = append(p.runs, t)
	}
	return err
}

// newRun is a run's Tx over p for the call whose context is ctx.
func (db *DB) newRun(ctx context.Context, p *physical, batch bool) *Tx {
	t := newTx(mark(ctx, &db.handle, batch), p, db.schema)
	t.run.caller, t.run.removals = ctx, db.hooks.before != nil
	return t
}
