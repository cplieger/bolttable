package bolttable

import (
	"context"

	"go.etcd.io/bbolt"
)

// MoveBucket takes both parent paths relative to the library bucket.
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

// See retiredTxHook for when the hook runs.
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

// Join the latest deletion run observed at entry, even if it has ended.
// Return true and nil if none started, or true with the run's result
// when completion is observed. If the wait observes cancellation,
// return false with ctx.Err() only if the run is pending on recheck.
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
