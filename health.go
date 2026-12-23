package bolttable

import (
	"sync"
	"sync/atomic"
	"time"
)

// WriteHealth is an open's write health, or a Live's across its opens,
// for a health check. The library owns it and records each storage
// outcome in the commit step, under the writer; an app only reads it. It
// is safe for concurrent use and satisfies health/v2's Signal, so an app
// registers it once at start-up.
type WriteHealth struct {
	// Live clears the slot on open failure or detach so later reads
	// cannot report the old fence.
	fence atomic.Pointer[atomic.Pointer[fence]] // set at open start
	rec   WriteRecord
	mu    sync.Mutex
}

// WriteRecord is WriteHealth's state at one moment.
type WriteRecord struct {
	LastErr     error     // the latest failure, kept after a recovery
	FirstFailed time.Time // start of the current failing run; zero when not failing
	LastFailed  time.Time
	LastOK      time.Time
	Failures    uint64 // every storage failure recorded; never reset
	Failing     bool   // the latest outcome recorded was a failure
	Fenced      bool   // the current open is fenced: read at the call from its fence, never recorded
}

// Record returns the current state.
func (h *WriteHealth) Record() WriteRecord {
	h.mu.Lock()
	r := h.rec
	h.mu.Unlock()
	if f := h.fence.Load(); f != nil {
		r.Fenced = f.Load() != nil
	}
	return r
}

// Healthy reports that neither Failing nor Fenced is set.
func (h *WriteHealth) Healthy() bool {
	r := h.Record()
	return !r.Failing && !r.Fenced
}

// WriteHealth answers the open's write health, which starts empty; a
// Live's open answers the Live's.
func (db *DB) WriteHealth() *WriteHealth { return db.ws.health }

// Record success after a physical commit so a no-op cannot heal write health.
func (h *WriteHealth) succeeded() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.rec.LastOK = time.Now()
	h.rec.Failing, h.rec.FirstFailed = false, time.Time{}
}

// Pass storage failures matching ErrCommit or ErrCommitUnknown to
// keep refusals out of write health.
func (h *WriteHealth) failed(err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if !h.rec.Failing {
		h.rec.FirstFailed = now
	}
	h.rec.LastErr, h.rec.LastFailed, h.rec.Failing = err, now, true
	h.rec.Failures++
}
