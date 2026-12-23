package bolttable

import (
	"go.etcd.io/bbolt"
)

// Retention answers the number of newest revisions this open's log
// keeps: Options.Retention, or 10,000 when it was 0.
func (db *DB) Retention() int { return int(db.keep) } //nolint:gosec // G115: keep is a non-negative int's value

// Cap keys per trim transaction so application writes can acquire
// the writer between chunks.
const logTrimChunkKeys = 1000

// logTrimTxHook observes committed, nonempty chunks. See turn.seen.
var logTrimTxHook func(id int, from, through uint64)

// logTrimStopHook receives DB.boundary's provisional stop reason.
var logTrimStopHook func(err error)

// A failed trim can wait for the next open because ReadTx.Since
// checks the requested position against the surviving log.
var logTrimWork = maintenanceWork{tx: (*DB).logTrimTx, stopHook: &logTrimStopHook, label: "change log's trim"}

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

type logTrimTx struct {
	id            int
	keys          int
	from, through uint64
}

// Find the keys inside the write transaction and delete the oldest first
// so concurrent writes cannot stale the selection and a crash between
// commits leaves a contiguous log.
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
	if _, err := db.commit(p, true); err != nil {
		return turn{err: err}
	}
	t = turn{rows: c.keys, done: c.keys < logTrimChunkKeys}
	if c.keys > 0 && logTrimTxHook != nil {
		t.seen = func() { logTrimTxHook(c.id, c.from, c.through) }
	}
	return t
}

// Restart at the first key after each deletion because
// [bbolt.Cursor.Delete] can make Next skip the following key.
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
