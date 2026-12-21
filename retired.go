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
	attemptsKeyName = []byte("attempts")
	retiredBucket   = []byte("retired")
)

// nextAttempt takes the next attempt number from the attempts record of
// lib, which checkLibrary found absent or 8 bytes wide, and writes it
// back.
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

// retiredParent answers retired/<attempt>/ under lib, then each bucket of
// path below it, creating each level it lacks.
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

// retiredAt is retiredParent under p's attempt: the first bucket a
// commit point or a Tx.Clear moves into the retired area takes the next
// attempt number when staging took none, so every move of the transaction
// shares one attempt and a transaction that moves nothing takes none.
func (p *plan) retiredAt(lib *bbolt.Bucket, path ...string) (*bbolt.Bucket, error) {
	if p.attempt == 0 {
		a, err := nextAttempt(lib)
		if err != nil {
			return nil, err
		}
		p.attempt = a
	}
	return retiredParent(lib, p.attempt, path...)
}

// moveBucket moves from's child bucket name, whole, under to. bbolt drops
// every write this transaction made inside the moved bucket before the
// move (TestMoveBucketDropsEarlierWrites), so a caller writes into it
// only afterwards, through to.
func moveBucket(from, to *bbolt.Bucket, name []byte) error {
	if err := from.MoveBucket(name, to); err != nil {
		return engineFault(fmt.Sprintf("move bucket %q", name), err)
	}
	return nil
}

// moveCleared moves each cleared table's whole bucket into
// retired/<attempt>/<namespace ID>/ under its table ID, and answers each
// moved rows bucket's sequence by table ID.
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
		to, err := p.retiredAt(lib, ct.d.ns.id)
		if err != nil {
			return nil, err
		}
		if err := moveBucket(nsb, to, id); err != nil {
			return nil, err
		}
	}
	return seqs, nil
}

// recreateCleared gives each cleared table its empty buckets, its rows
// bucket keeping the sequence it had, so no ID the table held is issued
// again.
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

// retiredTxHook, set only by tests, sees the keys each transaction of the
// deletion deleted, after it released the writer.
var retiredTxHook func(keys int)

// retiredStopHook, set only by tests, sees why the deletion's worker is
// about to leave, before it decides under the handle's lock.
var retiredStopHook func(err error)

// retiredWork is the retired area's deletion.
var retiredWork = maintenanceWork{tx: (*DB).retiredTx, stopHook: &retiredStopHook, label: "retired area's deletion", retries: retiredRetries, logs: true}

// retiredTx is one library write transaction of the deletion, which finds
// its keys inside itself, never from an earlier read. A simulated crash at
// its test fault ends the deletion.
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

// retiredChunk counts one transaction's removals against its bounds:
// entries and their bytes, every key and emptied bucket among them; keys,
// the data keys among them.
type retiredChunk struct{ entries, bytes, keys int }

// fits reports whether the transaction can remove one more entry of n
// bytes within its bounds; its first entry always fits.
func (c *retiredChunk) fits(n int) bool {
	return c.entries == 0 || c.entries < retiredChunkKeys && c.bytes+n <= retiredChunkBytes
}

func (c *retiredChunk) took(n int) { c.entries, c.bytes = c.entries+1, c.bytes+n }

// retire deletes retired/ under lib as far as the chunk's bounds allow,
// answering whether it is gone.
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

// empty deletes b's keys with a cursor and each child bucket once the walk
// has emptied it, deepest first, since bbolt's DeleteBucket walks every
// page of a non-empty subtree in one transaction; it answers whether b is
// empty. The cursor seeks the first key again after each deletion, since
// bbolt's Cursor.Delete leaves Next skipping the following key.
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
