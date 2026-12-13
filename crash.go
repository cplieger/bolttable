package bolttable

import (
	"context"
	"fmt"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

func init() {
	seam.Crash = func(h any, wait time.Duration) error {
		switch h := h.(type) {
		case *DB:
			return h.crash(wait)
		case *Live:
			return h.crash(wait)
		}
		return fmt.Errorf("%w: Crash of a %T", ErrMisuse, h)
	}
}

// crash stops db as a killed process would at a quiescent boundary:
// admission closes, deliveries not yet started are dropped, the calls in
// flight are waited for up to wait, then the engine, its descriptor and
// the lease are released with nothing a close does after the last commit.
// A wait that ends first answers the drain's *DrainError, db serving.
func (db *DB) crash(wait time.Duration) error {
	if db.live != nil {
		return fmt.Errorf("%w: Crash of a DB a Live owns", ErrMisuse)
	}
	db.mu.Lock()
	closed := db.closed
	db.mu.Unlock()
	if closed {
		return closedError(db.name)
	}
	if err := db.crashDrain(wait); err != nil {
		return err
	}
	db.lock.unadopt()
	_ = db.lock.Release()
	return nil
}

// crash is DB.crash on the handle's current open, after which the handle
// holds no open and no lease and answers ErrClosed.
func (l *Live) crash(wait time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	release, err := l.takeSlot(ctx, "crash")
	if err != nil {
		return err
	}
	defer release()
	l.mu.Lock()
	if l.final {
		l.mu.Unlock()
		return closedError(l.opts.Name)
	}
	db := l.open
	l.admitting = false
	l.mu.Unlock()
	if db != nil {
		if err := db.crashDrain(wait); err != nil {
			l.mu.Lock()
			l.admitting = true
			l.mu.Unlock()
			return err
		}
	}
	l.lock.unadopt()
	_ = l.lock.Release()
	l.mu.Lock()
	l.open, l.final = nil, true
	l.health.fence.Store(nil)
	l.mu.Unlock()
	return nil
}

// crashDrain drops the deliveries not yet started, drains within wait and
// releases the engine as a process exit does: no engine close error and no
// close fault is answered.
func (db *DB) crashDrain(wait time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	db.crashed.Store(true)
	if err := db.drain(ctx, "crash"); err != nil {
		db.crashed.Store(false)
		return err
	}
	db.mu.Lock()
	db.closed = true
	db.mu.Unlock()
	if db.ws != nil && db.ws.abandoned.Load() {
		releaseEngineFile(db.file)
		return nil
	}
	_ = engineClose(db.engine.Close)
	return nil
}
