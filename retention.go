package bolttable

import (
	"context"
	"errors"
	"sync"

	"go.etcd.io/bbolt"
)

// Retention answers the number of newest revisions this open's log
// keeps: Options.Retention, or 10,000 when it was 0.
func (db *DB) Retention() int { return int(db.keep) } //nolint:gosec // G115: keep is a non-negative int's value

// logTrimChunkKeys bounds each transaction of an open's trim, as the
// retired area's deletion is bounded and for the same reason: it runs
// beside the app's calls, so a writer queued behind it waits at most one
// short transaction.
const logTrimChunkKeys = 1000

// logTrimTxHook, set only by tests, sees each transaction of an open's
// trim after it released the writer: its engine transaction ID and the
// first and last revisions it deleted.
var logTrimTxHook func(id int, from, through uint64)

// logTrimStopHook, set only by tests, sees the error the trim's goroutine
// is about to stop with, before it records the stop.
var logTrimStopHook func(err error)

// logTrimRun is an open's trim of the change log after a retention cut:
// at most one goroutine. It logs nothing: a trim that stops leaves a
// contiguous log from a higher first key, which every read answers from,
// and the next open finishes it.
type logTrimRun struct {
	done    chan struct{} // closed when the last goroutine started stopped; nil when none started
	err     error         // why it stopped: nil when it finished
	mu      sync.Mutex
	left    bool // the log held entries at or below head − retention when the open admitted
	running bool
	again   bool // a failed drain resumed the handle while it ran: check the stop again before stopping
	closing bool // it stopped because the handle was draining or closed
}

// logTrimDue answers whether tx's log holds an entry at or below
// head − keep, which an open's trim deletes.
func logTrimDue(tx *bbolt.Tx, keep uint64) (bool, error) {
	h, err := readHead(tx)
	if err != nil || h.rev <= keep {
		return false, err
	}
	lb := tx.Bucket(libraryBucket).Bucket(logBucket)
	if lb == nil {
		return false, nil
	}
	first, ok := keyRev(firstKey(lb.Cursor()))
	return ok && first <= h.rev-keep, nil
}

// admitLogTrim starts the trim at the open's admission when it is due.
func (db *DB) admitLogTrim() {
	if db.logTrim.left {
		db.startLogTrim()
	}
}

// startLogTrim starts the trim unless it runs.
func (db *DB) startLogTrim() {
	r := &db.logTrim
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running {
		return
	}
	r.running, r.again, r.err, r.closing = true, false, nil, false
	r.done = make(chan struct{})
	go db.trimLog(db.hold(HolderMaintenance, "change log's trim"), r.done)
}

// resumeLogTrim restarts a trim a drain stopped, once that drain failed
// and the handle serves again. A goroutine still running may have seen
// the drain already, so it is told to check again before it stops.
func (db *DB) resumeLogTrim() {
	r := &db.logTrim
	r.mu.Lock()
	r.again = r.again || r.running
	resume := !r.running && r.closing
	r.mu.Unlock()
	if resume {
		db.startLogTrim()
	}
}

// trimLog is the trim's goroutine, holding h until it stops at its first
// failure, when the handle drains or is fenced, or when no entry at or
// below head − retention is left.
func (db *DB) trimLog(h *holder, done chan struct{}) {
	r := &db.logTrim
	for {
		var err error
		for finished := false; err == nil && !finished; {
			if err = db.maintenanceStop(); err == nil {
				finished, err = db.logTrimChunk()
			}
		}
		if logTrimStopHook != nil {
			logTrimStopHook(err)
		}
		_, closing := errors.AsType[*ClosedError](err)
		r.mu.Lock()
		if r.again && closing {
			r.again = false
			r.mu.Unlock()
			continue
		}
		r.running, r.err, r.closing = false, err, closing
		r.mu.Unlock()
		db.leave(h)
		close(done)
		return
	}
}

// logTrimChunk runs one transaction of the trim under the writer,
// answering whether the trim is done.
func (db *DB) logTrimChunk() (finished bool, err error) {
	_ = db.writer.acquire(context.Background())
	var d *delivery
	var c logTrimTx
	func() {
		defer db.writer.release()
		d, c, err = db.logTrimTx()
	}()
	if d != nil {
		d.run()
	}
	if c.keys > 0 && logTrimTxHook != nil {
		logTrimTxHook(c.id, c.from, c.through)
	}
	return err == nil && c.keys < logTrimChunkKeys, err
}

// logTrimTx is one transaction of the trim as it ran.
type logTrimTx struct {
	id            int
	keys          int
	from, through uint64
}

// logTrimTx is one library write transaction of the trim, which finds its
// keys inside itself: from the first stored key up through the head it
// reads less the retention, lowest first, so a crash between transactions
// leaves the log contiguous. It checks the stop again under the writer,
// since a fence can latch while it waits. A failed commit goes to
// latchFailed, whose delivery it answers for the caller to run once it
// releases the writer; the error joins a rollback's panic.
func (db *DB) logTrimTx() (_ *delivery, _ logTrimTx, err error) {
	if serr := db.maintenanceStop(); serr != nil {
		return nil, logTrimTx{}, serr
	}
	p, err := db.beginWrite()
	if err != nil {
		return nil, logTrimTx{}, err
	}
	defer func() {
		p.rollback()
		err = p.answer(err)
	}()
	c := logTrimTx{id: p.tx.ID()}
	if err := guardFault("log trim", func() error { return c.trim(p.tx, db.keep) }); err != nil {
		return nil, logTrimTx{}, err
	}
	p.writes = c.keys
	if err := db.handle.commit(p, true); err != nil {
		return db.latchFailed(p, err), logTrimTx{}, err
	}
	return nil, c, nil
}

// trim deletes up to logTrimChunkKeys entries of tx's log at or below
// head − keep. The cursor seeks the first key again after each deletion,
// since bbolt's Cursor.Delete leaves Next skipping the following key.
func (c *logTrimTx) trim(tx *bbolt.Tx, keep uint64) error {
	h, err := readHead(tx)
	if err != nil || h.rev <= keep {
		return err
	}
	lb := tx.Bucket(libraryBucket).Bucket(logBucket)
	if lb == nil {
		return nil
	}
	cur := lb.Cursor()
	for k, _ := cur.First(); k != nil && c.keys < logTrimChunkKeys; k, _ = cur.First() {
		rev, ok := keyRev(k)
		if !ok || rev > h.rev-keep {
			break
		}
		if err := cur.Delete(); err != nil {
			return engineFault("trim the change log", err)
		}
		if c.keys == 0 {
			c.from = rev
		}
		c.keys, c.through = c.keys+1, rev
	}
	return nil
}

// maintenanceStop answers why a maintenance goroutine (the retired
// area's deletion, the change log's trim) must stop before its next
// transaction: the handle draining or closed, or the open's fence.
func (db *DB) maintenanceStop() error {
	db.mu.Lock()
	closing := db.draining || db.closed
	db.mu.Unlock()
	if closing {
		return closedError(db.name)
	}
	if f := db.fenced(); f != nil {
		return f.err
	}
	return nil
}
