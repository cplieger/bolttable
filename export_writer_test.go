package bolttable

import (
	"time"

	"go.etcd.io/bbolt"
)

// Set and restore the bounds with no concurrent group formation
// or BatchBounds reads.
func SetBatchBounds(size int, delay time.Duration) (restore func()) {
	prevSize, prevDelay := batchSize, batchDelay
	batchSize, batchDelay = size, delay
	return func() { batchSize, batchDelay = prevSize, prevDelay }
}

func BatchBounds() (int, time.Duration) { return batchSize, batchDelay }

// See commitHook for scope. A nil hook result requires a successful
// call to the supplied commit.
func SetCommitHook(f func(commit func() error) error) (restore func()) {
	prev := commitHook
	commitHook = f
	return func() { commitHook = prev }
}

// SetBeginHook can fail reads and writes through beginTx. Direct
// beginEngine calls bypass it.
func SetBeginHook(f func() error) (restore func()) {
	prev := beginHook
	beginHook = f
	return func() { beginHook = prev }
}

// SetTxIDRecorder calls f with the ID of every engine write transaction
// a writer begins.
func SetTxIDRecorder(f func(id int)) (restore func()) {
	prev := txIDHook
	txIDHook = f
	return func() { txIDHook = prev }
}

// See runnerHook for lock ownership and membership when f runs.
func SetRunnerHook(f func()) (restore func()) {
	prev := runnerHook
	runnerHook = f
	return func() { runnerHook = prev }
}

func TxID(tx *Tx) int { return tx.read.tx.ID() }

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

// TxGet requires a live ReadTx. Copy the row so it can outlive the
// transaction.
func TxGet(r *ReadTx, key []byte) ([]byte, bool) {
	v := testRows(r.tx).Get(key)
	return append([]byte(nil), v...), v != nil
}

func testRows(tx *bbolt.Tx) *bbolt.Bucket {
	return tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket(rowsBucket)
}

func FormingMembers(db *DB) int {
	db.writer.groupMu.Lock()
	defer db.writer.groupMu.Unlock()
	if db.writer.forming == nil {
		return 0
	}
	return len(db.writer.forming.members)
}

// CallsInFlight counts all registered holders, including internal work.
func CallsInFlight(db *DB) int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return len(db.holders)
}

// See servesPredecessor for what this check proves after a failed commit.
func CommitKnown(served, attempted int) bool { return servesPredecessor(served, attempted) }
