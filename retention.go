package bolttable

import (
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

// logTrimStopHook, set only by tests, sees why the trim's worker is about
// to leave, before it decides under the handle's lock.
var logTrimStopHook func(err error)

// logTrimWork is an open's trim of the change log after a retention cut.
// It logs nothing and is not retried: a trim that ends leaves a
// contiguous log from a higher first key, which every read answers from,
// and the next open finishes it.
var logTrimWork = maintenanceWork{tx: (*DB).logTrimTx, stopHook: &logTrimStopHook, label: "change log's trim"}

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

// logTrimTx is one transaction of the trim as it ran.
type logTrimTx struct {
	id            int
	keys          int
	from, through uint64
}

// logTrimTx is one library write transaction of the trim, which finds its
// keys inside itself: from the first stored key up through the head it
// reads less the retention, lowest first, so a crash between transactions
// leaves the log contiguous.
func (db *DB) logTrimTx(*maintenance) (t turn) {
	p, err := db.beginWrite()
	if err != nil {
		return turn{err: err}
	}
	defer func() {
		p.rollback()
		t.err = p.answer(t.err)
	}()
	c := logTrimTx{id: p.tx.ID()}
	if err := guardFault("log trim", func() error { return c.trim(p.tx, db.keep) }); err != nil {
		return turn{err: err}
	}
	p.writes = c.keys
	if err := db.handle.commit(p, true); err != nil {
		db.latchFailed(p, err)
		return turn{err: err}
	}
	t = turn{rows: c.keys, done: c.keys < logTrimChunkKeys}
	if c.keys > 0 && logTrimTxHook != nil {
		t.seen = func() { logTrimTxHook(c.id, c.from, c.through) }
	}
	return t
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
