package bolttable

import (
	"encoding/binary"
	"fmt"
)

func DriftFlagged[K, V any](r *ReadTx, c *Counter[K, V]) bool {
	return c.def.flagged(tableBucket(r.tx, c.def.table).Bucket(countersBucket))
}

// StoredTotal answers the 8-byte total stored for c, whatever its flag.
func StoredTotal[K, V any](r *ReadTx, c *Counter[K, V]) (int64, bool) {
	v := tableBucket(r.tx, c.def.table).Bucket(countersBucket).Get([]byte(c.def.name))
	if len(v) != 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(v)), true
}

// Run CheckStructure's index checks so repair tests can verify indexes
// with stale stored counter totals.
func CheckIndexes(r *ReadTx) error {
	for _, d := range r.schema.tables {
		tb := tableBucket(r.tx, d)
		if tb == nil {
			return fmt.Errorf("table %s has no bucket", d.id)
		}
		for _, ix := range d.indexes {
			if err := checkIndex(tb, d, ix); err != nil {
				return err
			}
		}
	}
	return nil
}

// DeleteRawRow removes the encoded key from t's rows bucket, leaving its
// entries and totals as they are.
func DeleteRawRow(tx *Tx, t TableRef, key []byte) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, t.table()).Bucket(rowsBucket).Delete(key)
}

func CounterNamed[K, V any](t *Table[K, V], name string) *Counter[K, V] {
	for _, c := range t.def.counters {
		if c.name == name {
			return &Counter[K, V]{def: c}
		}
	}
	return nil
}

func SetDriftFlag[K, V any](tx *Tx, c *Counter[K, V]) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).Bucket(countersBucket).Put(c.def.flagKey(), []byte{})
}
