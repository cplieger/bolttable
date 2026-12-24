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
// handle after its last step and before any call is admitted, with its own
// copy of the open's Report, built once before the first hook. ctx carries
// a hook marker: writes through db with it are admitted; Open, Reopen and
// Close of this handle answer ErrReentrant, and db's Close ErrMisuse. A
// failed hook leaves the handle closed and the next open runs every hook
// again, so fn must be safe to rerun and must not keep db. A nil fn, or a
// call after the first open, answers ErrMisuse.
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
	fail := func(err error) error {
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
func (l *Live) runHook(ctx context.Context, fn openHook, db *DB, r *Report, i int, fail func(error) error) error {
	name := "hook " + strconv.Itoa(i)
	returned := false
	defer func() {
		if !returned {
			l.failed(fail(&CallbackError{Kind: CallbackOpen, Name: name, Err: recoveredPanic(Goexit{})}))
		}
	}()
	var err error
	pe := catch(func() { err = fn(ctx, db, r.clone()) })
	returned = true
	switch {
	case pe != nil:
		return &CallbackError{Kind: CallbackOpen, Name: name, Err: pe}
	case err != nil:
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
	r.epoch, r.data, r.fp = db.epoch, db.data, db.fp
	return db.buildReport(r), nil
}
