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

// crash simulates process exit at a quiescent boundary. If draining
// times out, it returns a *DrainError and the DB keeps serving with
// its lease.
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

// Set the crash flag before draining so delivery.run can see it.
// Skip Faults.Close and ignore close errors to model process exit.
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
	_ = engineClose(db.engine)
	return nil
}
