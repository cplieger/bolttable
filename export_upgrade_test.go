package bolttable

import (
	"context"
	"time"

	"go.etcd.io/bbolt"
)

// MoveBucket runs the commit point's move of name from the bucket at path
// from to the bucket at path to, both paths under the library bucket.
func MoveBucket(tx *bbolt.Tx, from, to [][]byte, name []byte) error {
	at := func(path [][]byte) *bbolt.Bucket {
		b := tx.Bucket(libraryBucket)
		for _, n := range path {
			b = b.Bucket(n)
		}
		return b
	}
	return moveBucket(at(from), at(to), name)
}

// SetCommitPointStatsHook makes f see the engine statistics of each
// commit point that commits, until restore.
func SetCommitPointStatsHook(f func(bbolt.TxStats)) (restore func()) {
	commitPointStatsHook = f
	return func() { commitPointStatsHook = nil }
}

// SetRetiredTxHook makes f see the keys each transaction of the retired
// area's deletion deleted, until restore.
func SetRetiredTxHook(f func(keys int)) (restore func()) {
	retiredTxHook = f
	return func() { retiredTxHook = nil }
}

// SetRetiredTxFault runs f before each transaction of the retired area's
// deletion commits, until restore; an error f answers fails that
// transaction.
func SetRetiredTxFault(f func() error) (restore func()) {
	retiredTxFault = f
	return func() { retiredTxFault = nil }
}

// SetRetiredRetryWait makes the deletion pause d before a retry, until
// restore.
func SetRetiredRetryWait(d time.Duration) (restore func()) {
	prev := retiredRetryWait
	retiredRetryWait = d
	return func() { retiredRetryWait = prev }
}

// SetRetiredStopHook makes f see the error the retired area's deletion is
// about to stop with, before it records the stop, until restore.
func SetRetiredStopHook(f func(err error)) (restore func()) {
	retiredStopHook = f
	return func() { retiredStopHook = nil }
}

// WaitRetiredDeletion waits within ctx for db's retired area's deletion to
// stop and answers why: nil when it finished or none started.
func WaitRetiredDeletion(ctx context.Context, db *DB) error {
	r := &db.retired
	r.mu.Lock()
	done := r.done
	r.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}
