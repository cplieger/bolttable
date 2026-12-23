package bolttable

import (
	"context"
	"encoding/binary"
)

// Count these raw edits so handle.commit skips its no-write rollback.
func SetHeadBytes(tx *Tx, b []byte) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Put(headKeyName, b)
}

func DeleteLogEntry(tx *Tx, rev uint64) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Bucket(logBucket).Delete(binary.BigEndian.AppendUint64(nil, rev))
}

func PutLogEntry(tx *Tx, rev uint64, entry []byte) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Bucket(logBucket).Put(binary.BigEndian.AppendUint64(nil, rev), entry)
}

// See logTrimTxHook for the writer release order.
func SetLogTrimTxHook(f func(id int, from, through uint64)) (restore func()) {
	prev := logTrimTxHook
	logTrimTxHook = f
	return func() { logTrimTxHook = prev }
}

// See DB.boundary for the stop hook's lock and recheck order.
func SetLogTrimStopHook(f func(err error)) (restore func()) {
	logTrimStopHook = f
	return func() { logTrimStopHook = nil }
}

// See WaitRetiredDeletion for the wait semantics.
func WaitLogTrim(ctx context.Context, db *DB) (joined bool, err error) {
	return waitMaintenance(ctx, db, &db.logTrim)
}
