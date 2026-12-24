package bolttable

import (
	"encoding/binary"
	"fmt"
	"math"

	"go.etcd.io/bbolt"
)

// NextID allocates the table's next sequence value, starting at 1. It
// never returns 0, never returns a value twice for the table, and never
// wraps. The value is provisional until the call's
// transaction commits: a rolled-back run, a Batch rerun included, gives it
// back, so a value is quoted outside the transaction only from AfterCommit.
// At the top of the range it answers an error.
func (t *Table[K, V]) NextID(tx *Tx) (uint64, error) {
	var id uint64
	err := tx.mutate(func() error {
		d := t.table()
		rows, err := tx.sequenceRows(d)
		if err != nil {
			return err
		}
		last, _ := rows.Cursor().Last()
		seq := d.highestKey(rows.Sequence(), last) // the stored number has no checksum
		if seq == math.MaxUint64 {
			return fmt.Errorf("%w: table %s", errSequenceExhausted, d.qualified())
		}
		if err := tx.setSequence(rows, seq+1); err != nil {
			return err
		}
		id = seq + 1
		return nil
	})
	return id, err
}

// sequenceRows admits a sequence change of d and answers its rows bucket,
// which holds the table's sequence.
func (tx *Tx) sequenceRows(d *tableDef) (*bbolt.Bucket, error) {
	if err := tx.admit(d, false); err != nil {
		return nil, err
	}
	return tableBucket(tx.read.tx, d).Bucket(rowsBucket), nil
}

// setSequence writes a table's sequence, a pending output of the
// transaction.
func (tx *Tx) setSequence(rows *bbolt.Bucket, seq uint64) error {
	if err := tx.wrote(rowsBucket, rows.SetSequence(seq)); err != nil {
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
