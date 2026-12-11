package bolttable

import (
	"encoding/binary"
	"fmt"
	"math"

	"go.etcd.io/bbolt"
)

// NextID allocates the table's next sequence value, starting at 1. It
// never returns 0, never returns a value twice for the table, and never
// wraps. It records no subject. The value is provisional until the call's
// transaction commits: a rolled-back run, a Batch rerun included, gives it
// back, so a value is quoted outside the transaction only from AfterCommit.
// At the top of the range it answers ErrSequenceExhausted, a fault.
func (t *Table[K, V]) NextID(tx *Tx) (uint64, error) {
	d := t.table()
	rows, err := tx.sequenceRows(d)
	if err != nil {
		return 0, err
	}
	seq := rows.Sequence()
	if seq == math.MaxUint64 {
		return 0, fmt.Errorf("%w: table %s", ErrSequenceExhausted, d.qualified())
	}
	if err := tx.setSequence(rows, seq+1); err != nil {
		return 0, err
	}
	return seq + 1, nil
}

// Sequence answers the table's sequence in r's snapshot: the last value
// NextID issued or an explicit key raised it to, 0 for none.
func (t *Table[K, V]) Sequence(r *ReadTx) (uint64, error) {
	if r == nil || r.done.Load() {
		return 0, ErrTxDone
	}
	d := t.table()
	if d == nil || d.ns.schema != r.schema {
		return 0, fmt.Errorf("%w: Sequence of a table of another schema", ErrMisuse)
	}
	tb := tableBucket(r.tx, d)
	if tb == nil || tb.Bucket(rowsBucket) == nil {
		return 0, &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
	}
	return tb.Bucket(rowsBucket).Sequence(), nil
}

// RaiseSequence raises the table's sequence to floor when it is below
// floor and never lowers it, inside tx: a rollback gives the raise back,
// and after its commit the next NextID answers above floor. A floor of
// math.MaxUint64 leaves the next NextID answering ErrSequenceExhausted.
// It is a mutation: ErrTxDone after the run.
func (t *Table[K, V]) RaiseSequence(tx *Tx, floor uint64) error {
	rows, err := tx.sequenceRows(t.table())
	if err != nil {
		return err
	}
	if floor <= rows.Sequence() {
		return nil
	}
	return tx.setSequence(rows, floor)
}

// sequenceRows admits a sequence change of d and answers its rows bucket,
// which holds the table's sequence.
func (tx *Tx) sequenceRows(d *tableDef) (*bbolt.Bucket, error) {
	if tx == nil {
		return nil, ErrTxDone
	}
	if err := tx.admit(d, false); err != nil {
		return nil, err
	}
	return tableBucket(tx.read.tx, d).Bucket(rowsBucket), nil
}

// setSequence writes a table's sequence, a pending output of the
// transaction.
func (tx *Tx) setSequence(rows *bbolt.Bucket, seq uint64) error {
	tx.phys.writes++
	if err := rows.SetSequence(seq); err != nil {
		return engineFault("set a sequence", err)
	}
	return nil
}

// raiseSequence plans an integer-key write's sequence raise: the key's
// ID when it is above the table's sequence, 0 for none.
func (w *rowWrite) raiseSequence() uint64 {
	if !w.d.intKey() || w.delete || len(w.key) != 8 {
		return 0
	}
	if id := binary.BigEndian.Uint64(w.key); id > w.tb.Bucket(rowsBucket).Sequence() {
		return id
	}
	return 0
}

// intKey reports whether d's key codec is exactly the core's Uint64Key,
// the one codec whose key bytes the library reads as an ID: a type
// embedding it may lay its bytes out otherwise.
func (d *tableDef) intKey() bool {
	_, ok := d.keyCodec.(Uint64Key)
	return ok
}
