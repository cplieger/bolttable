package bolttable

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Live is the one handle to a live store file. Every store of the file
// holds it, never a *DB, so a reopen serves all of them.
// Its methods are safe for concurrent use.
type Live struct {
	err    error // why the handle has no open: a failed open, close or hook
	schema *Schema
	lock   *Lock
	health *WriteHealth
	slot   chan struct{} // the maintenance slot Open, Reopen and Close share
	holder *holder       // the call holding the slot
	open   *DB           // the current open; nil while there is none
	// drained is the open a Reopen or Close closed, which Err reads
	// until that call ends.
	drained *DB
	hooks   []openHook
	path    string
	abs     string // path made absolute at NewLive, the file the lease covers
	opts    Options
	mu      sync.Mutex
	// admitting is set while the current open admits calls, cleared for
	// a drain and while there is no open.
	admitting bool
	opened    bool // an Open has run, so OnOpen is refused
	final     bool // Close has run
	ownLock   bool // the handle took its lease, so its Close releases it
}

// openAs is what an open serves: a Live's open with its cause, or with
// no live a plain Open or Create.
type openAs struct {
	live  *Live
	cause OpenCause
}

// health is the write health an open serving as records into: its
// Live's, else a new one.
func (as openAs) health() *WriteHealth {
	if as.live != nil {
		return as.live.health
	}
	return &WriteHealth{}
}

// slotWaitHook, nil outside tests, is called as an Open, Reopen or Close
// starts waiting for the maintenance slot.
var slotWaitHook func(op string)

// closeLeaseHook, nil outside tests, is called as a Close, its open
// closed, releases the lease.
var closeLeaseHook func()

// liveOpenHook, nil outside tests, sees each open a Live admits before its
// maintenance may start.
var liveOpenHook func(*Live, *DB)

// errNeverOpened is Err's answer on a handle never opened.
var errNeverOpened = errors.New("bolttable: the handle was never opened")

// NewLive takes the exclusive lease on path for the handle's life: o.Lock
// when set, which the handle adopts and never releases, otherwise one it
// takes, waiting up to o.LockWait bounded by ctx, which Close releases. It
// checks o as Open does and opens nothing: the handle is closed until Open
// opens it.
func NewLive(ctx context.Context, path string, s *Schema, o Options) (*Live, error) { //nolint:gocritic // hugeParam: Options by value is the exported signature
	o, err := admitOpen(s, &o)
	if err != nil {
		return nil, err
	}
	abs, err := storePath(path, true)
	if err != nil {
		return nil, err
	}
	lock, owned, err := takeLease(ctx, abs, &o, openLogger(o.Logger, o.Name))
	if err != nil {
		return nil, err
	}
	return &Live{schema: s, lock: lock, ownLock: owned, health: &WriteHealth{}, slot: make(chan struct{}, 1), path: path, abs: abs, opts: o}, nil
}

// Open opens a handle that is not open: its first open, or one a failed
// open, hook or close left closed. Its cause is OpenStart. It never creates
// the data file: a missing one answers a *FileError (FileData) wrapping
// fs.ErrNotExist and a zero-length or uninitialized one ErrInvalidFile,
// each leaving the handle closed; Create makes a new file. On an open
// handle it answers ErrMisuse; after Close, ErrClosed.
func (l *Live) Open(ctx context.Context) error {
	if err := refuseWait(ctx, l.owns, "Open"); err != nil {
		return err
	}
	release, err := l.takeSlot(ctx, "open")
	if err != nil {
		return err
	}
	defer release()
	l.mu.Lock()
	switch {
	case l.final:
		l.mu.Unlock()
		return closedError(l.opts.Name)
	case l.open != nil:
		l.mu.Unlock()
		return fmt.Errorf("%w: Open of an open handle", ErrMisuse)
	}
	l.opened = true
	l.mu.Unlock()
	return l.openAndAdmit(ctx, OpenStart)
}

// Reopen closes the handle's current open, if any, after draining it, and
// opens the same path again with cause OpenReopen. It lifts a write fence
// and ends the closed state a failed open, hook or close left. ctx must
// carry a deadline. A drain whose ctx ends first answers a *DrainError and
// leaves the open serving; a failed close answers an error wrapping
// ErrCloseFailed, joined with the open's fence when it was fenced, and
// leaves the handle closed. On a handle never opened it answers ErrMisuse;
// after Close, ErrClosed.
func (l *Live) Reopen(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return fmt.Errorf("%w: Reopen needs a context with a deadline", ErrMisuse)
	}
	if err := refuseWait(ctx, l.owns, "Reopen"); err != nil {
		return err
	}
	release, err := l.takeSlot(ctx, "reopen")
	if err != nil {
		return err
	}
	defer release()
	l.mu.Lock()
	switch {
	case l.final:
		l.mu.Unlock()
		return closedError(l.opts.Name)
	case !l.opened:
		l.mu.Unlock()
		return fmt.Errorf("%w: Reopen of a handle never opened", ErrMisuse)
	}
	db := l.open
	l.mu.Unlock()
	if db != nil {
		if err := l.drain(ctx, db, "reopen"); err != nil {
			return err
		}
		if ok, answer := l.closeOpen(db); !ok {
			return answer
		}
	}
	return l.openAndAdmit(ctx, OpenReopen)
}

// Close drains, closes the current open and releases the lease the
// handle took. It is final: every later call answers ErrClosed. ctx must
// carry a deadline. A second Close returns nil. An adopted Options.Lock is
// held until a terminal Close (nil, or the engine close's error) and not
// after, so its Release then succeeds; a Close whose deadline passes in
// the drain answers a *DrainError, keeps serving and keeps the Lock. A
// fenced open answers its *WriteFenceError, joined with the close's error
// when the close failed.
func (l *Live) Close(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return fmt.Errorf("%w: Close needs a context with a deadline", ErrMisuse)
	}
	if err := refuseWait(ctx, l.owns, "Close"); err != nil {
		return err
	}
	release, err := l.takeSlot(ctx, "close")
	if err != nil {
		return err
	}
	defer release()
	l.mu.Lock()
	if l.final {
		l.mu.Unlock()
		return nil
	}
	db := l.open
	l.mu.Unlock()
	var answer error
	if db != nil {
		if err := l.drain(ctx, db, "close"); err != nil {
			return err
		}
		_, answer = l.closeOpen(db)
	}
	if closeLeaseHook != nil {
		closeLeaseHook()
	}
	l.lock.unadopt()
	if l.ownLock {
		if err := l.lock.Release(); err != nil {
			answer = errors.Join(answer, err)
		}
	}
	l.mu.Lock()
	l.final, l.drained = true, nil
	l.mu.Unlock()
	return answer
}

// Err reports why the handle serves less than everything: nil while it
// is open, admitting calls and not write-fenced; nil also while a
// Reopen or Close holds admission closed (new calls answer ErrClosed at
// once), until that call ends; the open's *WriteFenceError while it is
// fenced, during such a call too; otherwise the error that closed it (a
// failed open, close or hook), ErrClosed after Close, or an error saying
// the handle was never opened.
func (l *Live) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case l.final:
		return closedError(l.opts.Name)
	case l.open != nil:
		return l.open.Err()
	case l.err != nil:
		return l.err
	case l.drained != nil:
		return l.drained.Err()
	}
	return errNeverOpened
}

// Report returns the current open's report, built now in one read
// transaction. A handle with no open answers its *ClosedError, which names
// no text of Err.
func (l *Live) Report(ctx context.Context) (Report, error) {
	if err := refuseNested(ctx, l.owns, l.abs, "Report", false); err != nil {
		return Report{}, err
	}
	db, err := l.current()
	if err != nil {
		return Report{}, err
	}
	return db.Report(ctx)
}

// Epoch returns the current open's epoch, zero while no open exists.
func (l *Live) Epoch() [16]byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.open == nil {
		return [16]byte{}
	}
	return l.open.epoch
}

// Path returns the path given to NewLive. Every open serves the file it
// named then, whatever the working directory is later.
func (l *Live) Path() string { return l.path }

// Name returns o.Name, the app's declared part name, fixed at NewLive.
func (l *Live) Name() string { return l.opts.Name }

// WriteHealth answers the handle's write health: one value for its life,
// recorded by every open, whose Fenced reads the current open's fence.
func (l *Live) WriteHealth() *WriteHealth { return l.health }

// View is DB.View on the current open, or the handle's *ClosedError.
func (l *Live) View(ctx context.Context, fn func(*ReadTx) error) error {
	if err := refuseNested(ctx, l.owns, l.abs, "View", false); err != nil {
		return err
	}
	db, err := l.current()
	if err != nil {
		return err
	}
	return db.View(ctx, fn)
}

// Update is DB.Update on the current open, or the handle's *ClosedError.
func (l *Live) Update(ctx context.Context, fn func(*Tx) error) error {
	if err := refuseNested(ctx, l.owns, l.abs, "Update", true); err != nil {
		return err
	}
	db, err := l.current()
	if err != nil {
		return err
	}
	return db.Update(ctx, fn)
}

// Batch is DB.Batch on the current open, or the handle's *ClosedError.
func (l *Live) Batch(ctx context.Context, fn func(*Tx) error) error {
	if err := refuseNested(ctx, l.owns, l.abs, "Batch", true); err != nil {
		return err
	}
	db, err := l.current()
	if err != nil {
		return err
	}
	return db.Batch(ctx, fn)
}

// owns reports whether m is a marker of one of the handle's opens.
func (l *Live) owns(m *marker) bool { return m.open != nil && m.open.live == l }

// current resolves the open a call reaches: the current open while it
// admits calls, else the handle's *ClosedError, whose class is the
// closing failure's.
func (l *Live) current() (*DB, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.open != nil && l.admitting {
		return l.open, nil
	}
	e := closedError(l.opts.Name)
	if c, ok := OutageClass(l.err); ok && !l.final && l.open == nil {
		e.Class = c
	}
	return nil, e
}

// takeSlot takes the maintenance slot within ctx and answers its release.
// On expiry Open answers ctx's error, Reopen and Close a *DrainError
// naming the slot's holder; a final handle, never maintained again,
// answers a release of nothing instead, so the caller answers its final
// state.
func (l *Live) takeSlot(ctx context.Context, op string) (func(), error) {
	me := newHolder(ctx, HolderMaintenance)
	if slotWaitHook != nil {
		slotWaitHook(op)
	}
	select {
	case l.slot <- struct{}{}:
	case <-ctx.Done():
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.final {
			return func() {}, nil
		}
		if op == "open" {
			return nil, ctx.Err()
		}
		var held []Holder
		if l.holder != nil {
			held = append(held, l.holder.report())
		}
		return nil, &DrainError{Op: op, Holders: held, Err: ctx.Err()}
	}
	l.mu.Lock()
	l.holder = me
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		l.holder = nil
		l.mu.Unlock()
		<-l.slot
	}, nil
}

// drain closes admission to db and waits for its holders within ctx; on
// expiry admission reopens and the *DrainError is answered.
func (l *Live) drain(ctx context.Context, db *DB, op string) error {
	l.mu.Lock()
	l.admitting = false
	l.mu.Unlock()
	if err := db.drain(ctx, op); err != nil {
		l.mu.Lock()
		l.admitting = true
		l.mu.Unlock()
		return err
	}
	return nil
}

// closeOpen closes the drained open db: ok when its engine closed, the
// answer then nil or its fence alone; otherwise the handle is left closed
// with Err the answer, which wraps ErrCloseFailed.
func (l *Live) closeOpen(db *DB) (ok bool, answer error) {
	closeErr := db.closeEngineOnce()
	answer = db.closeAnswer(closeErr)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.open = nil
	l.health.fence.Store(nil)
	if closeErr != nil {
		l.err = answer
		return false, answer
	}
	l.drained = db
	return true, answer
}

// openAndAdmit opens the path with cause, runs the hooks and admits
// calls; a failure leaves the handle closed with Err the answer.
func (l *Live) openAndAdmit(ctx context.Context, cause OpenCause) error {
	db, err := openStore(ctx, l.abs, l.schema, &l.opts, nil, openAs{live: l, cause: cause})
	if err == nil {
		err = l.runHooks(ctx, db)
	}
	if err != nil {
		l.failed(err)
		return err
	}
	l.mu.Lock()
	l.open, l.admitting, l.err, l.drained = db, true, nil, nil
	l.mu.Unlock()
	if liveOpenHook != nil {
		liveOpenHook(l, db)
	}
	db.admitMaintenance()
	return nil
}

// failed leaves the handle closed with Err set to err.
func (l *Live) failed(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.open, l.admitting, l.err, l.drained = nil, false, err, nil
	l.health.fence.Store(nil)
}

// closeEngineOnce marks the open closed and closes its engine by the one
// close rule, answering the engine close's error.
func (db *DB) closeEngineOnce() error {
	db.mu.Lock()
	db.closed = true
	db.mu.Unlock()
	return db.closeEngine()
}
