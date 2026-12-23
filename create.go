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
	return admitted(openStore(ctx, path, s, &o, &birth{schema: s, init: init, before: o.BeforeCommit, keep: o.retention()}, openAs{}))
}

type birth struct {
	schema *Schema
	init   func(*Tx) error
	before beforeCommitFunc
	data   *dataFile
	keep   uint64
	fp     fingerprintKey
}

// Install the schema before init can use its buckets. Mark init's context
// so nested lease calls cannot wait on Create's lease.
// The caller owns commit and rollback.
func (b *birth) write(ctx context.Context, path string, tx *bbolt.Tx) error {
	if err := guardFault("birth records", func() error { return b.records(tx) }); err != nil {
		return err
	}
	if b.init == nil {
		return nil
	}
	t := newTx(mark(ctx, marker{path: path}), &physical{tx: tx, keep: b.keep}, b.schema)
	t.run.birth, t.run.removals = true, b.before != nil
	t.read.data, t.read.fp = b.data, b.fp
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

// Write each manifest with its buckets in the caller's transaction
// so a failed birth can roll back both.
func (b *birth) records(tx *bbolt.Tx) error {
	fp, ferr := newFingerprintKey(tx)
	if ferr != nil {
		return ferr
	}
	b.fp = fp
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

// Start the file generation at 1 to match the nonzero initial table
// generations written by records.
func (b *birth) libraryRecords(lib *bbolt.Bucket) error {
	for _, r := range []struct{ key, value []byte }{
		{layoutKeyName, binary.BigEndian.AppendUint32(nil, servedLayout)},
		{schemaKeyName, []byte(b.schema.name)},
		{generationKeyName, binary.BigEndian.AppendUint64(nil, 1)},
	} {
		if err := lib.Put(r.key, r.value); err != nil {
			return engineFault("write a library record", err)
		}
	}
	return nil
}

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

type bucketMaker interface {
	CreateBucket(name []byte) (*bbolt.Bucket, error)
}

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

func runInit(init func(*Tx) error, tx *Tx) error {
	var err error
	if pe := catch(func() { err = init(tx) }); pe != nil {
		return &CallbackError{Kind: CallbackCreate, Err: pe}
	}
	return err
}

// Classify an unexpected engine failure as ErrInternal and project
// its cause through engineCause.
func engineFault(what string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrInternal, what, engineCause(err))
}
