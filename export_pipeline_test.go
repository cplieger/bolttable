package bolttable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"go.etcd.io/bbolt"
)

// UniqueEntryValue is a unique entry's stored value: the row key framed
// by its uvarint length, then the projection.
func UniqueEntryValue(rowKey, projection []byte) []byte {
	return append(append(binary.AppendUvarint(nil, uint64(len(rowKey))), rowKey...), projection...)
}

// NonUniqueEntryKey is a non-unique entry's stored key: the index key
// with each 0x00 written 0x00 0xFF, then 0x00 0x01, then the row key.
func NonUniqueEntryKey(indexKey, rowKey []byte) []byte {
	var b []byte
	for _, c := range indexKey {
		if c == 0 {
			b = append(b, 0, 0xFF)
		} else {
			b = append(b, c)
		}
	}
	return append(append(b, 0, 1), rowKey...)
}

// CheckStructure is the structural oracle over r's snapshot: every table
// of the open's schema has its rows bucket and each index its bucket, and
// each index bucket holds exactly the entries the table's rows produce,
// each row's key parsed and value decoded afresh, in the layout
// UniqueEntryValue and NonUniqueEntryKey state.
func CheckStructure(r *ReadTx) error {
	for _, d := range r.schema.tables {
		tb := tableBucket(r.tx, d)
		if tb == nil || tb.Bucket(rowsBucket) == nil {
			return fmt.Errorf("table %s has no rows bucket", d.id)
		}
		for _, ix := range d.indexes {
			if err := checkIndex(tb, d, ix); err != nil {
				return err
			}
		}
		if err := checkCounters(tb, d); err != nil {
			return err
		}
	}
	return nil
}

// checkCounters checks that d's counters bucket holds exactly one 8-byte
// total per counter, each the exact sum of its weights over d's rows,
// and no counters bucket when d declares no counter.
func checkCounters(tb *bbolt.Bucket, d *tableDef) error {
	cb := tb.Bucket(countersBucket)
	if len(d.counters) == 0 {
		if cb != nil {
			return fmt.Errorf("table %s declares no counter and holds a counters bucket", d.id)
		}
		return nil
	}
	if cb == nil {
		return fmt.Errorf("table %s has no counters bucket", d.id)
	}
	want := map[string]*big.Int{}
	for _, c := range d.counters {
		want[c.name] = new(big.Int)
	}
	err := tb.Bucket(rowsBucket).ForEach(func(k, v []byte) error {
		key, err := d.parse(bytes.Clone(k))
		if err != nil {
			return err
		}
		val, err := d.value(k, v, false)
		if err != nil {
			return err
		}
		for _, c := range d.counters {
			w, err := c.fn(key, val)
			if err != nil {
				return err
			}
			want[c.name].Add(want[c.name], big.NewInt(w))
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("table %s counters: %w", d.id, err)
	}
	got := map[string]*big.Int{}
	if err := cb.ForEach(func(k, v []byte) error {
		if len(v) != 8 {
			return fmt.Errorf("table %s: total %q of %d bytes", d.id, k, len(v))
		}
		got[string(k)] = big.NewInt(int64(binary.BigEndian.Uint64(v)))
		return nil
	}); err != nil {
		return err
	}
	if !maps.EqualFunc(got, want, func(a, b *big.Int) bool { return a.Cmp(b) == 0 }) {
		return fmt.Errorf("table %s holds totals %v, its rows give %v", d.id, got, want)
	}
	return nil
}

func checkIndex(tb *bbolt.Bucket, d *tableDef, ix *indexDef) error {
	ib := tb.Bucket(ix.bucket)
	if ib == nil {
		return fmt.Errorf("index %s has no bucket", ix.name)
	}
	want := map[string]string{}
	err := tb.Bucket(rowsBucket).ForEach(func(k, v []byte) error {
		key, err := d.parse(bytes.Clone(k))
		if err != nil {
			return err
		}
		val, err := d.value(k, v, false)
		if err != nil {
			return err
		}
		entries, err := ix.fn(key, val)
		if err != nil {
			return err
		}
		for _, e := range entries {
			sk, sv := string(e.Key), string(UniqueEntryValue(k, e.Value))
			if !ix.unique {
				sk, sv = string(NonUniqueEntryKey(e.Key, k)), string(e.Value)
			}
			if prev, ok := want[sk]; ok && prev != sv {
				return fmt.Errorf("index %s: rows give key %x two values", ix.name, sk)
			}
			want[sk] = sv
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("index %s: %w", ix.name, err)
	}
	got := map[string]string{}
	_ = ib.ForEach(func(k, v []byte) error {
		got[string(k)] = string(v)
		return nil
	})
	if !maps.Equal(got, want) {
		return fmt.Errorf("index %s holds %d entries %x, its rows produce %d: %x",
			ix.name, len(got), slices.Sorted(maps.Keys(got)), len(want), slices.Sorted(maps.Keys(want)))
	}
	return nil
}

// StoredEntry is one stored index entry as the file holds it.
type StoredEntry struct{ Key, Value []byte }

// StoredRow answers the encoded record stored at the encoded key in t's rows
// bucket, copied and without its checksum, and whether a row is stored
// there. A record whose checksum fails is answered as stored.
func StoredRow(r *ReadTx, t TableRef, key []byte) ([]byte, bool) {
	k, v := tableBucket(r.tx, t.table()).Bucket(rowsBucket).Cursor().Seek(key)
	if !bytes.Equal(k, key) || k == nil {
		return nil, false
	}
	if b, err := t.table().unseal(k, v); err == nil {
		v = b
	}
	return append([]byte{}, v...), true
}

// IndexStored answers every entry of ix's bucket in bucket order.
func IndexStored[K, V any](r *ReadTx, ix *Index[K, V]) []StoredEntry {
	var out []StoredEntry
	c := tableBucket(r.tx, ix.def.table).Bucket(ix.def.bucket).Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		out = append(out, StoredEntry{bytes.Clone(k), bytes.Clone(v)})
	}
	return out
}

// PutIndexEntry writes a raw entry into ix's bucket.
func PutIndexEntry[K, V any](tx *Tx, ix *Index[K, V], key, value []byte) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, ix.def.table).Bucket(ix.def.bucket).Put(key, value)
}

// DeleteIndexEntry removes a raw entry from ix's bucket.
func DeleteIndexEntry[K, V any](tx *Tx, ix *Index[K, V], key []byte) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, ix.def.table).Bucket(ix.def.bucket).Delete(key)
}

// PutRawRow writes value, sealed, at the encoded key in t's rows bucket.
func PutRawRow(tx *Tx, t TableRef, key, value []byte) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, t.table()).Bucket(rowsBucket).Put(key, t.table().seal(key, value))
}

// DeleteTableBucket removes the bucket name ("r", or an index's
// IndexBucketName) from t's table bucket.
func DeleteTableBucket(tx *Tx, t TableRef, name string) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, t.table()).DeleteBucket([]byte(name))
}

// IndexBucketName answers the name of ix's bucket in its table's bucket.
func IndexBucketName[K, V any](ix *Index[K, V]) string { return string(ix.def.bucket) }

// Fingerprint answers key's fingerprint in r's file.
func Fingerprint(r *ReadTx, key []byte) string { return r.fingerprint(key) }

// SetBucketWriteRecorder calls f with the bucket name of every write the
// pipeline makes: "r" for a row, an index's bucket name for an entry.
func SetBucketWriteRecorder(f func(bucket string)) (restore func()) {
	prev := bucketWriteHook
	bucketWriteHook = f
	return func() { bucketWriteHook = prev }
}

// SetCodecCopyRecorder calls f with "key" or "value" each time the
// pipeline copies an app encoder's result.
func SetCodecCopyRecorder(f func(which string)) (restore func()) {
	prev := codecCopyHook
	codecCopyHook = f
	return func() { codecCopyHook = prev }
}

// CounterBucketName is the name of a table's counters bucket, as
// SetBucketWriteRecorder reports its writes.
var CounterBucketName = string(countersBucket)

// PutStoredTotal writes value as c's stored total.
func PutStoredTotal[K, V any](tx *Tx, c *Counter[K, V], value []byte) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).Bucket(countersBucket).Put([]byte(c.def.name), value)
}

// DeleteStoredTotal removes c's stored total.
func DeleteStoredTotal[K, V any](tx *Tx, c *Counter[K, V]) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).Bucket(countersBucket).Delete([]byte(c.def.name))
}

// DeleteCounterBucket removes the counters bucket of c's table.
func DeleteCounterBucket[K, V any](tx *Tx, c *Counter[K, V]) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).DeleteBucket(countersBucket)
}

// SetEngineReadFault makes f run inside every read's engine access, where
// a panic stands for the engine meeting a page it cannot read.
func SetEngineReadFault(f func()) (restore func()) {
	prev := readFaultHook
	readFaultHook = f
	return func() { readFaultHook = prev }
}

// PutNestedBucket creates a nested bucket at the encoded key in t's rows
// bucket, in place of any row stored there, which no table holds.
func PutNestedBucket(tx *Tx, t TableRef, key []byte) error {
	tx.phys.writes++
	rows := tableBucket(tx.read.tx, t.table()).Bucket(rowsBucket)
	if err := rows.Delete(key); err != nil {
		return err
	}
	_, err := rows.CreateBucket(key)
	return err
}

// PutNestedIndexBucket creates a nested bucket at key in ix's bucket, in
// place of any entry stored there, which no index holds.
func PutNestedIndexBucket[K, V any](tx *Tx, ix *Index[K, V], key []byte) error {
	tx.phys.writes++
	b := tableBucket(tx.read.tx, ix.def.table).Bucket(ix.def.bucket)
	if err := b.Delete(key); err != nil {
		return err
	}
	_, err := b.CreateBucket(key)
	return err
}

// SealRecord is value as the table of ID table stores it at key.
func SealRecord(table string, key, value []byte) []byte {
	return (&tableDef{id: table}).seal(key, value)
}
