package bolttable

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
)

// Update runs fn in a write transaction of its own and commits it. It
// waits for the writer; a ctx that ends there, or after fn and before the
// commit, rolls back and answers ctx.Err(), and the commit never reads ctx.
// A poisoned Tx rolls back whatever ctx did, answering the fault, or fn's
// error when it matches it, else both joined. Other answers: fn's error as
// is, ErrCommit or ErrCommitUnknown, and at once ErrClosed or ErrMisuse (a
// nil fn), each one of WriteOutcome's four outcomes. A panic in fn rolls
// back and reaches the caller.
func (db *DB) Update(ctx context.Context, fn func(*Tx) error) error {
	if err := db.admitWrite(ctx, fn); err != nil {
		return err
	}
	defer db.leave()
	return db.update(ctx, fn)
}

func (db *DB) admitWrite(ctx context.Context, fn func(*Tx) error) error {
	if fn == nil {
		return fmt.Errorf("%w: a write of a nil function", ErrMisuse)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !db.admit() {
		return closedError(db.name)
	}
	return nil
}

// writer is an open's writer lock, its forming Batch group and the open's
// logger. No code takes the group mutex and then the writer: the runner
// takes the group mutex only while it holds the writer.
type writer struct {
	lock    chan struct{} // capacity one: a cancellable mutex held across each physical commit
	forming *group
	logger  *slog.Logger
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
// Update, or a Batch member's solo run. Its deferred clean-up rolls back
// and releases the writer on every path, a panic or Goexit in fn included.
func (db *DB) update(ctx context.Context, fn func(*Tx) error) error {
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
	err = runUpdate(p, db.schema, fn)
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

func runUpdate(p *physical, s *Schema, fn func(*Tx) error) error {
	t := newTx(p, s)
	defer t.read.end()
	return t.answer(fn(t))
}
