package bolttable

import (
	"context"
	"encoding/binary"
	"fmt"

	"go.etcd.io/bbolt"
)

// Create makes a new store at path under s, mode 0600, and opens it as
// Open does. A data path that exists answers a *FileError (FileData)
// wrapping fs.ErrExist, the file untouched. The store is built in work/
// and linked whole; init, when not nil, runs in its birth transaction, so
// the file appears only with init's rows. init's error is returned as is,
// a poisoned Tx's answer as Update gives it, and its panic as a
// *CallbackError of kind CallbackCreate, each linking nothing. A failure
// after the link leaves a complete store for Open.
func Create(ctx context.Context, path string, s *Schema, o Options, init func(*Tx) error) (*DB, error) { //nolint:gocritic // hugeParam: Options by value is the exported signature
	o, err := admitOpen(s, &o)
	if err != nil {
		return nil, err
	}
	return openStore(ctx, path, s, &o, &birth{schema: s, build: o.Build, init: init, before: o.BeforeCommit, keep: o.retention()}, openAs{})
}

// birth is a new store's birth transaction: the library bucket and the
// records it adds at creation, every declared namespace's manifest and
// buckets, then init's rows.
type birth struct {
	schema *Schema
	init   func(*Tx) error
	before beforeCommitFunc
	data   *dataFile // the work/ file the birth writes
	build  string
	keep   uint64 // Options.retention, which the logged birth trims by
}

// write runs the birth of the store at path in tx, which the caller
// commits or rolls back; init's Tx context is ctx with a marker of no open.
func (b *birth) write(ctx context.Context, path string, tx *bbolt.Tx) error {
	if err := b.records(tx); err != nil {
		return err
	}
	if b.init == nil {
		return nil
	}
	t := newTx(mark(ctx, marker{path: path}), &physical{tx: tx, keep: b.keep}, b.schema)
	t.run.birth, t.run.removals = true, b.before != nil
	t.read.data = b.data
	defer t.read.end()
	initErr := runInit(b.init, t)
	t.read.end()
	if initErr == nil && t.fault == nil {
		initErr = runInit(func(t *Tx) error { return t.finish(b.before) }, t)
	}
	if err := t.answer(initErr); err != nil {
		return err
	}
	return t.phys.writeStamp()
}

// records writes the schema's own records: the library bucket's, then
// every namespace's manifest and buckets.
func (b *birth) records(tx *bbolt.Tx) error {
	if _, err := newFingerprintKey(tx); err != nil {
		return err
	}
	lib := tx.Bucket(libraryBucket)
	if err := b.libraryRecords(lib); err != nil {
		return err
	}
	manifests, err := createBucket(lib, manifestBucket)
	if err != nil {
		return err
	}
	generations := map[string]uint64{}
	for _, d := range b.schema.tables {
		generations[d.id] = 1
	}
	for _, ns := range b.schema.namespaces {
		m, _ := b.schema.manifestOf(ns, generations).encode()
		if err := manifests.Put([]byte(ns.id), m); err != nil {
			return engineFault("write a manifest", err)
		}
		if err := b.namespaceBuckets(tx, ns); err != nil {
			return err
		}
	}
	return nil
}

// libraryRecords writes the layout, the schema name, the build and the
// file-wide generation counter, written at 1, the generation of every
// table the birth creates, so no stored table has generation zero.
func (b *birth) libraryRecords(lib *bbolt.Bucket) error {
	for _, r := range []struct{ key, value []byte }{
		{layoutKeyName, binary.BigEndian.AppendUint32(nil, servedLayout)},
		{schemaKeyName, []byte(b.schema.name)},
		{buildKeyName, []byte(b.build)},
		{generationKeyName, binary.BigEndian.AppendUint64(nil, 1)},
	} {
		if err := lib.Put(r.key, r.value); err != nil {
			return engineFault("write a library record", err)
		}
	}
	return nil
}

// namespaceBuckets creates ns's bucket, and in it each table's bucket with
// its rows bucket and each index's bucket.
func (b *birth) namespaceBuckets(tx *bbolt.Tx, ns *Namespace) error {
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
		if err := tb.Bucket(countersBucket).Put([]byte(c.name), make([]byte, 8)); err != nil {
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

// runInit runs Create's init; a panic answers a *CallbackError of kind
// CallbackCreate.
func runInit(init func(*Tx) error, tx *Tx) (err error) {
	returned := false
	defer func() {
		if !returned {
			err = &CallbackError{Kind: CallbackCreate, Err: recoveredPanic(recover())}
		}
	}()
	err = init(tx)
	returned = true
	return err
}

// engineFault is an engine error the library's own structure prevents:
// a defect, answered as ErrInternal wrapping its projection (engineCause),
// whose errnos stay in the chain and whose engine sentinels stay text.
func engineFault(what string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrInternal, what, engineCause(err))
}
