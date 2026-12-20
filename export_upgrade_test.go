package bolttable

import (
	"context"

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

// SetRetiredStopHook makes f see why the retired area's deletion's worker
// is about to leave, before it decides, until restore.
func SetRetiredStopHook(f func(err error)) (restore func()) {
	retiredStopHook = f
	return func() { retiredStopHook = nil }
}

// ErrMaintenanceExit is the end of a maintenance goroutine that left by
// runtime.Goexit.
var ErrMaintenanceExit = errMaintenanceExit

// WaitRetiredDeletion waits within ctx for the latest worker of db's
// retired area's deletion to leave: joined reports that it left or none
// started, err then why (nil when nothing was left); else err is ctx's.
func WaitRetiredDeletion(ctx context.Context, db *DB) (joined bool, err error) {
	return waitMaintenance(ctx, db, &db.retired)
}

func waitMaintenance(ctx context.Context, db *DB, m *maintenance) (joined bool, err error) {
	db.mu.Lock()
	run := m.run
	db.mu.Unlock()
	if run == nil {
		return true, nil
	}
	select {
	case <-run.done:
		return true, run.err
	case <-ctx.Done():
	}
	select {
	case <-run.done:
		return true, run.err
	default:
		return false, ctx.Err()
	}
}
