package bolttable

import (
	"context"
	"errors"
	"fmt"
	"strconv"
)

// openHook is an OnOpen function.
type openHook func(ctx context.Context, db *DB, r Report) error

// OnOpen registers fn to run, in registration order, at every open of the
// handle after its last step and before any call is admitted, with the
// open's Report built once before the first hook. ctx carries a hook
// marker: writes through db with it are admitted; Open, Reopen and Close
// of this handle answer ErrReentrant, and db's Close ErrMisuse. A failed
// hook leaves the handle closed and the next open runs every hook again,
// so fn must be safe to rerun and must not keep db. A nil fn, or a call
// after the first open, answers ErrMisuse.
func (l *Live) OnOpen(fn func(ctx context.Context, db *DB, r Report) error) error {
	if fn == nil {
		return fmt.Errorf("%w: OnOpen of a nil function", ErrMisuse)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.opened || l.final {
		return fmt.Errorf("%w: OnOpen after the handle's first open", ErrMisuse)
	}
	l.hooks = append(l.hooks, fn)
	return nil
}

// runHooks builds db's report and runs each hook in order under a hook
// context derived from ctx. A hook's error or panic is a *CallbackError of
// kind CallbackOpen naming its registration index; the unpublished open,
// which no call holds, is then closed with no drain, its close's failure
// joined. A hook that ends its goroutine through runtime.Goexit leaves the
// handle closed the same way before the goroutine ends.
func (l *Live) runHooks(ctx context.Context, db *DB) error {
	if len(l.hooks) == 0 {
		return nil
	}
	closed := false
	fail := func(err error) error {
		if closed {
			return err
		}
		closed = true
		if cerr := db.closeEngineOnce(); cerr != nil {
			return errors.Join(err, cerr)
		}
		return err
	}
	r, err := openReport(db)
	if err != nil {
		return fail(err)
	}
	hctx := mark(ctx, marker{open: &db.handle, path: db.path, kind: markHook})
	for i, fn := range l.hooks {
		if err := l.runHook(hctx, fn, db, &r, i, fail); err != nil {
			return fail(err)
		}
	}
	return nil
}

// runHook runs hook i, answering its *CallbackError.
func (l *Live) runHook(ctx context.Context, fn openHook, db *DB, r *Report, i int, fail func(error) error) (err error) {
	name := "hook " + strconv.Itoa(i)
	returned := false
	defer func() {
		if returned {
			return
		}
		if v := recover(); v != nil {
			err = &CallbackError{Kind: CallbackOpen, Name: name, Err: recoveredPanic(v)}
			return
		}
		// A Goexit ends the goroutine here; panic(nil) under
		// GODEBUG=panicnil=1 returns err.
		l.failed(fail(&CallbackError{Kind: CallbackOpen, Name: name, Err: recoveredPanic(Goexit{})}))
		err = &CallbackError{Kind: CallbackOpen, Name: name, Err: recoveredPanic(nil)}
	}()
	err = fn(ctx, db, *r)
	returned = true
	if err != nil {
		return &CallbackError{Kind: CallbackOpen, Name: name, Err: err}
	}
	return nil
}

// openReport is db's report for its hooks, built in one read transaction.
func openReport(db *DB) (Report, error) {
	tx, err := db.begin(false)
	if err != nil {
		return Report{}, db.beginFailure("begin the open report's transaction", err)
	}
	defer func() { _ = tx.Rollback() }()
	r := newReadTx(context.Background(), tx, db.schema)
	r.epoch, r.data = db.epoch, db.data
	return db.buildReport(r)
}
