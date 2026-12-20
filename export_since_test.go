package bolttable

import (
	"context"
	"encoding/binary"
)

// SetHeadBytes writes the head record's bytes by hand, counted as one
// engine write.
func SetHeadBytes(tx *Tx, b []byte) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Put(headKeyName, b)
}

// DeleteLogEntry deletes the stored log entry at rev by hand, counted as
// one engine write.
func DeleteLogEntry(tx *Tx, rev uint64) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Bucket(logBucket).Delete(binary.BigEndian.AppendUint64(nil, rev))
}

// PutLogEntry writes entry at rev by hand, counted as one engine write.
func PutLogEntry(tx *Tx, rev uint64, entry []byte) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Bucket(logBucket).Put(binary.BigEndian.AppendUint64(nil, rev), entry)
}

// SetLogTrimTxHook calls f after each transaction of an open's trim
// releases the writer, with its engine transaction ID and the first and
// last revisions it deleted.
func SetLogTrimTxHook(f func(id int, from, through uint64)) (restore func()) {
	prev := logTrimTxHook
	logTrimTxHook = f
	return func() { logTrimTxHook = prev }
}

// SetLogTrimStopHook makes f see why an open's trim's worker is about to
// leave, before it decides, until restore.
func SetLogTrimStopHook(f func(err error)) (restore func()) {
	logTrimStopHook = f
	return func() { logTrimStopHook = nil }
}

// WaitLogTrim waits within ctx for the latest worker of db's open's trim
// to leave, answering why: nil when nothing was left or none started.
func WaitLogTrim(ctx context.Context, db *DB) error { return waitMaintenance(ctx, db, &db.logTrim) }
