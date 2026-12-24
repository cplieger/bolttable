package bolttable

import (
	"context"
	"fmt"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

func init() {
	seam.Crash = func(h any, wait time.Duration) error {
		if db, ok := h.(*DB); ok {
			return db.crash(wait)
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
	db.mu.Lock()
	closed := db.closed
	db.mu.Unlock()
	if closed {
		return closedError(db.name)
	}
	if err := db.crashDrain(wait); err != nil {
		return err
	}
	close(db.done)
	db.lock.unadopt()
	_ = db.lock.Release()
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
