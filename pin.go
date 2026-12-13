package bolttable

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"time"
)

// Pin returns a DB bound to the current open and its release, for work
// spanning several transactions that must not cross a reopen. Until
// release, the pin is a call in flight that Reopen and Close wait for and
// name in a *DrainError. The pinned DB's Close answers ErrMisuse; after
// release its calls answer ErrClosed and WriteHealth the open's value.
// release is idempotent, and a pin leaves a drain when its last call
// returns. Pin answers ErrClosed while admission is closed, ctx.Err() for
// a done ctx; ctx's label names it. A dropped pin is logged and released.
func (l *Live) Pin(ctx context.Context) (*DB, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	db, err := l.current()
	if err != nil {
		return nil, nil, err
	}
	c, ok := db.admit(ctx, HolderPin, nil)
	if !ok {
		return nil, nil, closedError(db.name)
	}
	p := &pinState{h: &db.handle, holder: c, logger: db.writer.logger}
	pinned := &DB{dbOpen: db.dbOpen, pin: p}
	runtime.AddCleanup(pinned, (*pinState).leaked, p)
	// release keeps pinned reachable, so a pin whose release is still held
	// is never reported dropped.
	return pinned, func() {
		p.release()
		runtime.KeepAlive(pinned)
	}, nil
}

// pinState is one pin: its holder in the open's registry, which leaves
// once the pin is released and its last call has returned. It holds no
// reference to its pinned DB, so the DB's cleanup can run.
type pinState struct {
	h        *handle
	holder   *holder
	logger   *slog.Logger
	mu       sync.Mutex
	calls    int
	released bool
}

// enter counts a call of the pin; false once it is released.
func (p *pinState) enter() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.released {
		return false
	}
	p.calls++
	return true
}

func (p *pinState) exit() {
	p.mu.Lock()
	p.calls--
	last := p.released && p.calls == 0
	p.mu.Unlock()
	if last {
		p.h.leave(p.holder)
	}
}

func (p *pinState) release() {
	p.mu.Lock()
	first := !p.released
	p.released = true
	idle := first && p.calls == 0
	p.mu.Unlock()
	if idle {
		p.h.leave(p.holder)
	}
}

// isReleased reports whether p, a pinned DB's pin or nil, is released.
func (p *pinState) isReleased() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.released
}

// leaked is a dropped pinned DB's cleanup: an unreleased pin is logged
// with its label and age, and released.
func (p *pinState) leaked() {
	p.mu.Lock()
	released := p.released
	p.mu.Unlock()
	if released {
		return
	}
	r := p.holder.report()
	eventPinLeaked.log(p.logger, r.Label, time.Since(r.Started).String())
	p.release()
}
