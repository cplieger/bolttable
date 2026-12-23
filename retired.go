package bolttable

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// The library bucket's upgrade records: the last attempt number
// issued, and the retired area that holds moved-out buckets until the
// background deletion removes them.
var (
	attemptsKeyName = []byte(LibraryAttempts)
	retiredBucket   = []byte(LibraryRetired)
)

// nextAttempt relies on checkLibrary to reject a non-eight-byte attempt
// record before Uint64 decodes it.
func nextAttempt(lib *bbolt.Bucket) (uint64, error) {
	var last uint64
	if b := lib.Get(attemptsKeyName); b != nil {
		last = binary.BigEndian.Uint64(b)
	}
	if last == math.MaxUint64 {
		return 0, fmt.Errorf("%w: the attempt counter", ErrSequenceExhausted)
	}
	if err := lib.Put(attemptsKeyName, binary.BigEndian.AppendUint64(nil, last+1)); err != nil {
		return 0, engineFault("write the attempt counter", err)
	}
	return last + 1, nil
}

func retiredParent(lib *bbolt.Bucket, attempt uint64, path ...string) (*bbolt.Bucket, error) {
	names := make([][]byte, 0, 2+len(path))
	names = append(names, retiredBucket, binary.BigEndian.AppendUint64(nil, attempt))
	for _, n := range path {
		names = append(names, []byte(n))
	}
	b := lib
	for _, name := range names {
		next, err := b.CreateBucketIfNotExists(name)
		if err != nil {
			return nil, engineFault("create a retired-area bucket", err)
		}
		b = next
	}
	return b, nil
}

// Assign the attempt before any bucket moves. Reuse the staging number
// so every move in the transaction shares one retired area.
func (p *plan) takeAttempt(lib *bbolt.Bucket) (err error) {
	if p.attempt == 0 {
		p.attempt, err = nextAttempt(lib)
	}
	return err
}

// Move first, then write through the destination. bbolt can discard
// writes to that bucket made before the move in the same transaction
// (TestMoveBucketDropsEarlierWrites).
func moveBucket(from, to *bbolt.Bucket, name []byte) error {
	if err := from.MoveBucket(name, to); err != nil {
		return engineFault(fmt.Sprintf("move bucket %q", name), err)
	}
	return nil
}

func (p *plan) moveCleared(tx *bbolt.Tx) (map[string]uint64, error) {
	if len(p.cleared) == 0 {
		return nil, nil
	}
	lib := tx.Bucket(libraryBucket)
	seqs := make(map[string]uint64, len(p.cleared))
	for _, ct := range p.cleared {
		nsb := tx.Bucket([]byte(ct.d.ns.id))
		id := []byte(ct.d.id)
		if rb := nsb.Bucket(id).Bucket(rowsBucket); rb != nil {
			seqs[ct.d.id] = rb.Sequence()
		}
		to, err := retiredParent(lib, p.attempt, ct.d.ns.id)
		if err != nil {
			return nil, err
		}
		if err := moveBucket(nsb, to, id); err != nil {
			return nil, err
		}
	}
	return seqs, nil
}

// Preserve the rows sequence so NextID cannot repeat a committed
// allocation after a clear.
func (p *plan) recreateCleared(tx *bbolt.Tx, seqs map[string]uint64) error {
	for _, ct := range p.cleared {
		nsb := tx.Bucket([]byte(ct.d.ns.id))
		if err := tableBuckets(nsb, ct.d); err != nil {
			return err
		}
		if err := nsb.Bucket([]byte(ct.d.id)).Bucket(rowsBucket).SetSequence(seqs[ct.d.id]); err != nil {
			return engineFault("set a cleared table's sequence", err)
		}
	}
	return nil
}

// The retired area's deletion's bounds: each transaction removes at most
// retiredChunkKeys entries (keys and emptied buckets) or retiredChunkBytes
// bytes of them, a single larger entry alone, because it runs beside the
// app's calls and a writer queued behind it waits at most one
// transaction; a failed transaction is retried after retiredRetryWait up
// to retiredRetries times in a row, and the failure after them ends the
// deletion until the next open.
const (
	retiredChunkKeys  = 1000
	retiredChunkBytes = 1 << 20
	retiredRetries    = 3
	retiredRetryWait  = time.Second
)

// retiredTxHook can report removals from a chunk that did not commit.
// See turn.seen.
var retiredTxHook func(keys int)

// retiredStopHook receives DB.boundary's provisional stop reason.
var retiredStopHook func(err error)

var retiredWork = maintenanceWork{tx: (*DB).retiredTx, stopHook: &retiredStopHook, label: "retired area's deletion", retries: retiredRetries, logs: true}

// Find keys in the write transaction because a separate read could
// leave the deletion working from stale keys.
func (db *DB) retiredTx(m *maintenance) (t turn) {
	p, err := db.beginWrite()
	if err != nil {
		return turn{err: err}
	}
	defer func() {
		p.rollback()
		t.err = p.answer(t.err)
	}()
	c := &retiredChunk{}
	var finished bool
	err = guardFault("retired area", func() (rerr error) { finished, rerr = c.retire(p.tx.Bucket(libraryBucket)); return rerr })
	t.rows = c.keys
	if retiredTxHook != nil {
		t.seen = func() { retiredTxHook(c.keys) }
	}
	if err != nil {
		t.err = err
		return t
	}
	p.writes = c.entries
	m.chunks++
	if err := db.ws.upgradeFault(seam.StepRetiredChunk, m.chunks); err != nil {
		t.err, t.final = err, err == seam.ErrCrash
		return t
	}
	if _, err := db.commit(p, true); err != nil {
		t.err = err
		return t
	}
	t.done = finished
	return t
}

// Empty buckets count against the deletion budget, while only data
// keys count toward the reported deletion total.
type retiredChunk struct{ entries, bytes, keys int }

// Always admit the first entry so an oversized entry cannot stall
// cleanup.
func (c *retiredChunk) fits(n int) bool {
	return c.entries == 0 || c.entries < retiredChunkKeys && c.bytes+n <= retiredChunkBytes
}

func (c *retiredChunk) took(n int) { c.entries, c.bytes = c.entries+1, c.bytes+n }

func (c *retiredChunk) retire(lib *bbolt.Bucket) (bool, error) {
	r := lib.Bucket(retiredBucket)
	if r == nil {
		return true, nil
	}
	if gone, err := c.empty(r); err != nil || !gone {
		return false, err
	}
	if !c.fits(len(retiredBucket)) {
		return false, nil
	}
	if err := lib.DeleteBucket(retiredBucket); err != nil {
		return false, engineFault("delete the retired area", err)
	}
	c.took(len(retiredBucket))
	return true, nil
}

// Empty child buckets first because [bbolt.Bucket.DeleteBucket] walks a
// nonempty subtree in one transaction. Restart at the first key after
// [bbolt.Cursor.Delete] because Next can skip the following key.
func (c *retiredChunk) empty(b *bbolt.Bucket) (bool, error) {
	cur := b.Cursor()
	for k, v := cur.First(); k != nil; k, v = cur.First() {
		if child := b.Bucket(k); child != nil {
			gone, err := c.empty(child)
			if err != nil || !gone || !c.fits(len(k)) {
				return false, err
			}
			if err := b.DeleteBucket(k); err != nil {
				return false, engineFault("delete a retired bucket", err)
			}
			c.took(len(k))
			continue
		}
		if !c.fits(len(k) + len(v)) {
			return false, nil
		}
		if err := cur.Delete(); err != nil {
			return false, engineFault("delete a retired key", err)
		}
		c.took(len(k) + len(v))
		c.keys++
	}
	return true, nil
}
