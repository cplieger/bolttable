package bolttable

import (
	"time"

	"go.etcd.io/bbolt"
)

// SetBatchBounds lowers the group bounds until restore is called.
func SetBatchBounds(size int, delay time.Duration) (restore func()) {
	prevSize, prevDelay := batchSize, batchDelay
	batchSize, batchDelay = size, delay
	return func() { batchSize, batchDelay = prevSize, prevDelay }
}

// BatchBounds answers the group bounds in force.
func BatchBounds() (int, time.Duration) { return batchSize, batchDelay }

// SetCommitHook makes every engine Commit go through f, which gets the
// engine's own Commit.
func SetCommitHook(f func(commit func() error) error) (restore func()) { return swap(&commitHook, f) }

// SetBeginHook makes every engine transaction begin answer f's error
// when it is not nil.
func SetBeginHook(f func() error) (restore func()) { return swap(&beginHook, f) }

// SetTxIDRecorder calls f with the ID of every engine write transaction
// a writer begins.
func SetTxIDRecorder(f func(id int)) (restore func()) { return swap(&txIDHook, f) }

// SetRunnerHook calls f as each group's runner starts.
func SetRunnerHook(f func()) (restore func()) { return swap(&runnerHook, f) }

// TxID answers the engine transaction ID tx runs in.
func TxID(tx *Tx) int { return tx.read.tx.ID() }

// ReadTxID answers the engine transaction ID r reads.
func ReadTxID(r *ReadTx) int { return r.tx.ID() }

// TxPut writes key and value into the users table's rows bucket of the
// tests' store schema as raw bytes, counted as one engine write.
func TxPut(tx *Tx, key, value []byte) error {
	if !tx.read.state.enter() {
		return ErrTxDone
	}
	defer tx.read.state.exit()
	if err := testRows(tx.read.tx).Put(key, value); err != nil {
		return err
	}
	tx.phys.writes++
	return nil
}

// TxGet reads a key TxPut wrote, copied.
func TxGet(r *ReadTx, key []byte) ([]byte, bool) {
	v := testRows(r.tx).Get(key)
	return append([]byte(nil), v...), v != nil
}

func testRows(tx *bbolt.Tx) *bbolt.Bucket {
	return tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket(rowsBucket)
}

// FormingMembers answers the number of calls in db's forming group.
func FormingMembers(db *DB) int {
	db.writer.groupMu.Lock()
	defer db.writer.groupMu.Unlock()
	if db.writer.forming == nil {
		return 0
	}
	return len(db.writer.forming.members)
}

// CallsInFlight answers the number of holders db's registry holds.
func CallsInFlight(db *DB) int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return len(db.holders)
}

// SetLatchHook calls f once the open's fence is published.
func SetLatchHook(f func()) (restore func()) { return swap(&latchHook, f) }

// SetRollbackPanicFirst makes every engine rollback of a write transaction
// panic before it runs, leaving the engine's writer lock held, until
// restore is called.
func SetRollbackPanicFirst() (restore func()) {
	prev := rollbackHook
	rollbackHook = func(func() error) error { panic("engine rollback") }
	return func() { rollbackHook = prev }
}

// SetRollbackPanicWith makes every engine rollback of a write
// transaction panic with v after it ran, until restore is called.
func SetRollbackPanicWith(v any) (restore func()) {
	prev := rollbackHook
	rollbackHook = func(rollback func() error) error {
		_ = rollback()
		panic(v)
	}
	return func() { rollbackHook = prev }
}

// SetRollbackPanic makes every engine rollback of a write transaction
// panic after it ran, until restore is called.
func SetRollbackPanic() (restore func()) {
	prev := rollbackHook
	rollbackHook = func(rollback func() error) error {
		_ = rollback()
		panic("engine rollback")
	}
	return func() { rollbackHook = prev }
}

// CommitKnown is the meta check's classifier: true when the ID the engine
// serves after a failed Commit places the failure before the meta write.
func CommitKnown(served, attempted int) bool {
	return classifyMeta(served, attempted) == commitKnown
}

// swap sets *p to v until restore is called.
func swap[T any](p *T, v T) (restore func()) {
	prev := *p
	*p = v
	return func() { *p = prev }
}
