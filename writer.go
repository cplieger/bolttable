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
	lock    chan struct{} // capacity one: a cancellable mutex held across each physical commit
	forming *group
	logger  *slog.Logger
	last    lastStamp
	groupMu sync.Mutex
}

func newWriter(l *slog.Logger) writer { return writer{lock: make(chan struct{}, 1), logger: l} }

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
	err = runUpdate(mark(ctx, &db.handle, batch), p, db.schema, fn)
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

// runUpdate answers fn's run once the Tx has ended, so a fault from a
// call a leaked goroutine still had in progress is part of the answer.
func runUpdate(ctx context.Context, p *physical, s *Schema, fn func(*Tx) error) error {
	t := newTx(ctx, p, s)
	defer t.read.end()
	err := fn(t)
	t.read.end()
	return t.answer(err)
}
