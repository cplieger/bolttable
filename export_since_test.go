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

// SetLogTrimStopHook makes f see the error an open's trim is about to
// stop with, before it records the stop, until restore.
func SetLogTrimStopHook(f func(err error)) (restore func()) {
	logTrimStopHook = f
	return func() { logTrimStopHook = nil }
}

// WaitLogTrim waits for db's open's trim to stop, answering why it
// stopped: nil when it finished or never started.
func WaitLogTrim(ctx context.Context, db *DB) error {
	db.logTrim.mu.Lock()
	done := db.logTrim.done
	db.logTrim.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	db.logTrim.mu.Lock()
	defer db.logTrim.mu.Unlock()
	return db.logTrim.err
}
