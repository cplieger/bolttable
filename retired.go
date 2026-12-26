package bolttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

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

// retiredParent answers retired/<attempt>/<namespace ID>/ under lib,
// creating each level it lacks.
func retiredParent(lib *bbolt.Bucket, attempt uint64, ns string) (*bbolt.Bucket, error) {
	b := lib
	for _, name := range [][]byte{retiredBucket, binary.BigEndian.AppendUint64(nil, attempt), []byte(ns)} {
		next, err := b.CreateBucketIfNotExists(name)
		if err != nil {
			return nil, engineFault("create a retired-area bucket", err)
		}
		b = next
	}
	return b, nil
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

// moveCleared takes the commit point's attempt number and moves each
// cleared table's whole bucket into retired/<attempt>/<namespace ID>/
// under its table ID, answering each moved rows bucket's sequence by
// table ID.
func (p *plan) moveCleared(tx *bbolt.Tx) (map[string]uint64, error) {
	if len(p.cleared) == 0 {
		return nil, nil
	}
	lib := tx.Bucket(libraryBucket)
	attempt, err := nextAttempt(lib)
	if err != nil {
		return nil, err
	}
	p.attempt = attempt
	seqs := make(map[string]uint64, len(p.cleared))
	for _, ct := range p.cleared {
		nsb := tx.Bucket([]byte(ct.d.ns.id))
		id := []byte(ct.d.id)
		if rb := nsb.Bucket(id).Bucket(rowsBucket); rb != nil {
			seqs[ct.d.id] = rb.Sequence()
		}
		to, err := retiredParent(lib, attempt, ct.d.ns.id)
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

// The retired area's deletion's bounds: each transaction deletes at
// most retiredChunkKeys keys or retiredChunkBytes bytes, because it runs
// beside the app's calls and a writer queued behind it waits at most one
// transaction; a failed transaction is retried after retiredRetryWait,
// and the retiredFailures-th failure in a row stops the deletion until
// the next open.
const (
	retiredChunkKeys  = 1000
	retiredChunkBytes = 1 << 20
	retiredFailures   = 3
	retiredRetryWait  = time.Second
)

// retiredTxHook, set only by tests, sees the keys each transaction of the
// deletion deleted, after it released the writer.
var retiredTxHook func(keys int)

// retiredTxFault, set only by tests, runs before each transaction of the
// deletion commits; a non-nil error fails that transaction.
var retiredTxFault func() error

// retiredStopHook, set only by tests, sees the error the deletion's
// goroutine is about to stop with, before it records the stop.
var retiredStopHook func(err error)

// retiredRun is an open's retired area's deletion: at most one goroutine,
// which a start while it runs makes walk retired/ again before it
// finishes.
type retiredRun struct {
	done    chan struct{} // closed when the last goroutine started stopped; nil when none started
	err     error         // why it stopped: nil when it finished
	mu      sync.Mutex
	left    bool // retired/ held something when the open admitted
	running bool
	again   bool
	closing bool // it stopped because the handle was draining or closed
}

// admitRetired starts the deletion at the open's admission when retired/
// held something.
func (db *DB) admitRetired() {
	if db.retired.left {
		db.startRetired()
	}
}

// startRetired starts the deletion, or makes the running one walk
// retired/ again.
func (db *DB) startRetired() {
	r := &db.retired
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running {
		r.again = true
		return
	}
	r.running, r.again, r.err, r.closing = true, false, nil, false
	r.done = make(chan struct{})
	go db.deleteRetired(db.hold(HolderMaintenance, "retired area's deletion"), r.done)
}

// resumeRetired restarts a deletion a drain stopped, once that drain
// failed and the handle serves again. A goroutine still running may have
// seen the drain already, so it is told to check again before it stops.
func (db *DB) resumeRetired() {
	r := &db.retired
	r.mu.Lock()
	r.again = r.again || r.running
	resume := !r.running && r.closing
	r.mu.Unlock()
	if resume {
		db.startRetired()
	}
}

// deleteRetired is the deletion's goroutine, holding h until it stops.
func (db *DB) deleteRetired(h *holder, done chan struct{}) {
	r := &db.retired
	var deleted, failures int
	for {
		err := db.maintenanceStop()
		if err == nil {
			var keys int
			var finished bool
			keys, finished, err = db.retiredChunk()
			deleted += keys
			var again bool
			if again, err = db.retiredAfter(err, finished, &failures); again {
				continue
			}
		}
		if retiredStopHook != nil {
			retiredStopHook(err)
		}
		_, closing := errors.AsType[*ClosedError](err)
		r.mu.Lock()
		if r.again && (err == nil || closing) {
			r.again = false
			r.mu.Unlock()
			continue
		}
		r.running, r.err, r.closing = false, err, closing
		r.mu.Unlock()
		if err == nil {
			eventRetiredDeleted.log(db.writer.logger, strconv.Itoa(deleted))
		}
		db.leave(h)
		close(done)
		return
	}
}

// retiredAfter decides after one transaction of the deletion: true to run
// the next, after a retry's pause when it failed, else the error it stops
// with, the transaction's own, nil when retired/ is gone. A drain that
// stops a failed deletion joins its *ClosedError, which resumeRetired
// needs to restart it.
func (db *DB) retiredAfter(err error, finished bool, failures *int) (bool, error) {
	switch stop := db.maintenanceStop(); {
	case err == nil && !finished:
		*failures = 0
		return true, nil
	case err == nil:
		return false, nil
	case stop != nil:
		if _, drain := errors.AsType[*ClosedError](stop); drain && !errors.Is(err, ErrClosed) {
			return false, errors.Join(err, stop)
		}
		return false, err
	case *failures+1 < retiredFailures:
		*failures++
		eventRetiredRetried.log(db.writer.logger, errorType(err))
		if db.retiredPause() {
			return true, nil
		}
		return false, closedError(db.name)
	default:
		eventRetiredStopped.log(db.writer.logger, errorType(err))
		return false, err
	}
}

// retiredPause waits retiredRetryWait before a retry, answering false
// when a drain begins first, so a Close never waits out the pause.
func (db *DB) retiredPause() bool {
	db.mu.Lock()
	stop := db.stop
	db.mu.Unlock()
	t := time.NewTimer(retiredRetryWait)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-stop:
		return false
	}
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

// retiredChunk runs one transaction of the deletion under the writer,
// answering the keys it deleted and whether retired/ is gone.
func (db *DB) retiredChunk() (keys int, finished bool, err error) {
	_ = db.writer.acquire(context.Background())
	var d *delivery
	func() {
		defer db.writer.release()
		d, keys, finished, err = db.retiredTx()
	}()
	if d != nil {
		d.run()
	}
	if retiredTxHook != nil {
		retiredTxHook(keys)
	}
	return keys, finished, err
}

// retiredTx is one library write transaction of the deletion, which finds
// its keys inside itself, never from an earlier read. A failed commit
// goes to latchFailed, whose delivery it answers for the caller to run
// once it releases the writer; the error joins a rollback's panic.
func (db *DB) retiredTx() (d *delivery, keys int, finished bool, err error) {
	if serr := db.maintenanceStop(); serr != nil {
		return nil, 0, false, serr
	}
	p, err := db.beginWrite()
	if err != nil {
		return nil, 0, false, err
	}
	defer func() {
		p.rollback()
		err = p.answer(err)
	}()
	c := &retiredChunk{}
	if ferr := guardFault("retired area", func() (rerr error) { finished, rerr = c.retire(p.tx.Bucket(libraryBucket)); return rerr }); ferr != nil {
		return nil, c.keys, false, ferr
	}
	p.writes = c.writes
	if retiredTxFault != nil {
		if err := retiredTxFault(); err != nil {
			return nil, 0, false, err
		}
	}
	if err := db.handle.commit(p, true); err != nil {
		return db.latchFailed(p, err), c.keys, false, err
	}
	return nil, c.keys, finished, nil
}

// retiredChunk counts one transaction's deletions against its bounds.
type retiredChunk struct{ keys, bytes, writes int }

func (c *retiredChunk) full() bool {
	return c.keys >= retiredChunkKeys || c.bytes >= retiredChunkBytes
}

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
	if err := lib.DeleteBucket(retiredBucket); err != nil {
		return false, engineFault("delete the retired area", err)
	}
	c.writes++
	return true, nil
}

// empty deletes b's keys with a cursor and each child bucket once the walk
// has emptied it, deepest first, since bbolt's DeleteBucket walks every
// page of a non-empty subtree in one transaction; it answers whether b is
// empty. The cursor seeks the first key again after each deletion, since
// bbolt's Cursor.Delete leaves Next skipping the following key, and stops at
// a key its deletion left (keyLeft).
func (c *retiredChunk) empty(b *bbolt.Bucket) (bool, error) {
	cur := b.Cursor()
	var last []byte
	for k, v := cur.First(); k != nil; k, v = cur.First() {
		if child := b.Bucket(k); child != nil {
			if gone, err := c.drop(b, child, k); err != nil || !gone {
				return false, err
			}
			continue
		}
		if err := keyLeft(last, k); err != nil {
			return false, err
		}
		if c.full() {
			return false, nil
		}
		last = append(last[:0], k...)
		if err := cur.Delete(); err != nil {
			return false, engineFault("delete a retired key", err)
		}
		c.keys, c.bytes, c.writes = c.keys+1, c.bytes+len(k)+len(v), c.writes+1
	}
	return true, nil
}

// drop deletes b's child bucket k once empty has emptied it, answering
// whether it is gone.
func (c *retiredChunk) drop(b, child *bbolt.Bucket, k []byte) (bool, error) {
	if gone, err := c.empty(child); err != nil || !gone {
		return false, err
	}
	if err := b.DeleteBucket(k); err != nil {
		return false, engineFault("delete a retired bucket", err)
	}
	c.writes++
	return true, nil
}

// keyLeft refuses k when it is last, the key just deleted: bbolt v1.5.1's
// Delete searches the page for its key and, where a damaged page's keys are
// out of order, misses it without an error, so the loop would never end.
func keyLeft(last, k []byte) error {
	if bytes.Equal(last, k) {
		return fmt.Errorf("%w: key order", ErrInvalidFile)
	}
	return nil
}
