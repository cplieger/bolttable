package bolttable

import (
	"encoding/binary"
	"fmt"

	"go.etcd.io/bbolt"
)

// birth is a new store's first transaction: the library bucket and its
// records, and every declared table, empty.
type birth struct {
	schema *Schema
	keyID  string
}

// records writes the library bucket's records, then every table's description and buckets.
func (b birth) records(tx *bbolt.Tx) error {
	if err := newFingerprintKey(tx); err != nil {
		return err
	}
	lib := tx.Bucket(libraryBucket)
	if err := b.libraryRecords(lib); err != nil {
		return err
	}
	if b.keyID != "" {
		if err := lib.Put(keyIDName, sealed(libraryName, keyIDName, []byte(b.keyID))); err != nil {
			return engineFault("write the key's number", err)
		}
	}
	tables, err := createBucket(lib, tablesBucket)
	if err != nil {
		return err
	}
	for _, d := range b.schema.tables {
		if err := tables.Put([]byte(d.id), sealed(libraryName, []byte(d.id), d.tableForm().encode())); err != nil {
			return engineFault("describe a table", err)
		}
	}
	for _, ns := range b.schema.namespaces {
		if err := b.namespaceBuckets(tx, ns); err != nil {
			return err
		}
	}
	return nil
}

// libraryRecords writes the layout and the schema's name.
func (b birth) libraryRecords(lib *bbolt.Bucket) error {
	for _, r := range []struct{ key, value []byte }{
		{layoutKeyName, binary.BigEndian.AppendUint32(nil, servedLayout)},
		{schemaKeyName, []byte(b.schema.name)},
	} {
		if err := lib.Put(r.key, r.value); err != nil {
			return engineFault("write a library record", err)
		}
	}
	return nil
}

// namespaceBuckets creates ns's bucket, and in it each table's bucket with
// its rows bucket and each index's bucket.
func (b birth) namespaceBuckets(tx *bbolt.Tx, ns *Namespace) error {
	nsb, err := createBucket(tx, []byte(ns.id))
	if err != nil {
		return err
	}
	for _, t := range b.schema.tables {
		if t.ns != ns {
			continue
		}
		if err := tableBuckets(nsb, t); err != nil {
			return err
		}
	}
	return nil
}

// tableBuckets creates t's bucket in nsb with every bucket t records and a
// zero total per counter.
func tableBuckets(nsb *bbolt.Bucket, t *tableDef) error {
	tb, err := createBucket(nsb, []byte(t.id))
	if err != nil {
		return err
	}
	for _, name := range t.bucketNames() {
		if _, err := createBucket(tb, name); err != nil {
			return err
		}
	}
	for _, c := range t.counters {
		if err := tb.Bucket(countersBucket).Put([]byte(c.name), c.sealed(0)); err != nil {
			return engineFault("write a counter total", err)
		}
	}
	return nil
}

// bucketMaker is what holds buckets: a transaction or a bucket.
type bucketMaker interface {
	CreateBucket(name []byte) (*bbolt.Bucket, error)
}

// errBucketFault, set only by tests, is the engine's answer to the next
// bucket a birth creates.
var errBucketFault error

func createBucket(parent bucketMaker, name []byte) (*bbolt.Bucket, error) {
	if errBucketFault != nil {
		return nil, engineFault("create a bucket", errBucketFault)
	}
	b, err := parent.CreateBucket(name)
	if err != nil {
		return nil, engineFault("create a bucket", err)
	}
	return b, nil
}

// engineFault is an engine error the library's own structure prevents:
// a defect, answered as errInternal wrapping it.
func engineFault(what string, err error) error {
	return fmt.Errorf("%w: %s: %w", errInternal, what, err)
}
