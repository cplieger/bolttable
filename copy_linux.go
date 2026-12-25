package bolttable

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.etcd.io/bbolt"
)

// CopyTo writes a copy of the store to path, a new file, and answers what is
// in it. The copy is an ordinary store file for its owner alone, with the
// records and no lists; the groups a NamespaceOptions leaves out are empty in
// it. It is one moment of the store, writes go on beside it, and it is read
// back whole before its name appears. A damaged record answers ErrCorrupt and
// leaves no copy. An open of a copy brings it into the build's form and calls
// Options.Restored.
func (db *DB) CopyTo(ctx context.Context, path string) (StoreContents, error) {
	if err := db.refuseNested(ctx, "CopyTo", false); err != nil {
		return StoreContents{}, err
	}
	abs, err := storePath(path, true)
	if err != nil {
		return StoreContents{}, err
	}
	h, ok := db.admit(holdCopy)
	if !ok {
		return StoreContents{}, closedError(db.name)
	}
	defer db.leave(h)
	dir, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return StoreContents{}, fileError(fileCopy, filepath.Dir(abs), err)
	}
	defer func() { _ = dir.Close() }()
	root, base := dataDir(dir), filepath.Base(abs)
	part := freshWorkName(base) + ".part" // two calls never meet
	if _, err = root.Lstat(base); err == nil {
		return StoreContents{}, fileError(fileCopy, abs, fs.ErrExist)
	}
	defer func() { _ = root.Remove(part) }()
	if fail := db.writeCopy(ctx, root, part); fail != nil {
		return StoreContents{}, fail
	}
	c, err := look(ctx, root.path(part))
	if err != nil {
		return StoreContents{}, err
	}
	if n := c.Damaged(); n > 0 {
		return c, fmt.Errorf("%w: %s in the copy that were whole in the store", ErrCorrupt, plural(n, "record"))
	}
	return c, linkNew(root, part, base, root)
}

// writeCopy writes the copy as the new file name in root. With
// Options.Copied it first writes a whole store without a name, runs the
// function there, and writes the copy from that one, so nothing of what the
// function replaced is left in the copy's empty pages.
func (db *DB) writeCopy(ctx context.Context, root dirRoot, name string) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	read, err := db.begin(false)
	if err != nil {
		return db.beginFailure("begin the copy's read", err)
	}
	defer func() { _ = read.Rollback() }()
	p := &plan{emptied: map[*Namespace]string{}}
	err = guardFault("copy", func() (err error) { _, p.forms, err = storedForms(read, db.schema); return err })
	if err != nil {
		return err
	}
	for _, ns := range db.schema.namespaces {
		switch {
		case ns.clearable:
			p.emptied[ns] = "it can be fetched again, so the copy leaves it out"
		case ns.notCopied:
			p.emptied[ns] = "the app keeps it out of copies"
		}
	}
	s := secondFile{p: p, schema: db.schema, read: read, work: root, fp: db.fp}
	last := func(s secondFile, src *bbolt.DB) error {
		s.bare, s.mark = true, &copyMark{Made: time.Now().UTC().Truncate(time.Second), App: db.app}
		return db.inNewFile(root, name, func(e *bbolt.DB) (bool, error) {
			s.w = &copyWriter{done: ctx.Done(), dst: e}
			err := s.fill(ctx, src, "copy")
			return s.stuck, err
		})
	}
	if db.copied == nil {
		id, err := libraryRecord(read, keyIDName)
		if err != nil {
			return err
		}
		s.keyID = string(id)
		return last(s, db.engine)
	}
	return db.inNewFile(root, name, func(e *bbolt.DB) (bool, error) {
		if err := root.Remove(name); err != nil {
			return false, fileError(fileCopy, root.path(name), err)
		}
		first := s
		first.w = &copyWriter{done: ctx.Done(), dst: e}
		if err := first.fill(ctx, db.engine, "copy"); err != nil {
			return first.stuck, err
		}
		_ = read.Rollback() // the store may use its old pages again
		stuck, err := appInFile{schema: db.schema, fp: db.fp, path: db.path, now: db.clock}.run(ctx, e, db.copied, callbackCopied)
		if err != nil {
			return stuck, err
		}
		if s.read, err = beginEngine(e, false); err != nil {
			return false, engineFault("begin the read of the copy", err)
		}
		defer func() { _ = s.read.Rollback() }()
		return false, last(s, e)
	})
}

// ReadCopy calls fn with some tables of the copy at path as they would be
// after a restore, while the store goes on as it is: in the build's form,
// however old the copy is, with Options.Restored run. Only the records of
// tables are there, every other table is empty: a large copy costs little more
// than being read once, and a damaged record elsewhere in it does not matter.
// fn may write what it read into the store. A copy that a restore would refuse
// is refused here too.
func (db *DB) ReadCopy(ctx context.Context, path string, tables []TableRef, fn func(r *ReadTx) error) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	if err := db.refuseNested(ctx, "ReadCopy", false); err != nil {
		return err
	}
	only := map[*tableDef]bool{}
	for _, t := range tables {
		if t == nil || t.table() == nil || t.table().ns.schema != db.schema {
			return fmt.Errorf("%w: ReadCopy of a table of another schema", ErrMisuse)
		}
		only[t.table()] = true
	}
	if fn == nil {
		return fmt.Errorf("%w: ReadCopy with a nil function", ErrMisuse)
	}
	h, ok := db.admit(holdCopy)
	if !ok {
		return closedError(db.name)
	}
	defer db.leave(h)
	src, err := openLook(ctx, path, quiet)
	if err != nil {
		return err
	}
	defer func() { _ = engineClose(src.Close) }()
	s := secondFile{schema: db.schema}
	err = readLibrary(src, func(tx *bbolt.Tx) (fail error) {
		s.fp = fileKey(tx)
		s.p, fail = db.planOf(tx)
		return fail
	})
	if err != nil {
		return err
	}
	s.p.only, s.p.refetch = only, nil
	if s.read, err = beginEngine(src, false); err != nil {
		return engineFault("begin the read of the copy", err)
	}
	defer func() { _ = s.read.Rollback() }()
	return db.lock.private(func(p *privateDir) error {
		s.work = p.work
		name := freshWorkName("read")
		return db.inNewFile(p.work, name, func(e *bbolt.DB) (bool, error) {
			if fail := p.work.Remove(name); fail != nil { // nothing is left of it, however this ends
				return false, fileError(fileCopy, p.work.path(name), fail)
			}
			s.w = &copyWriter{done: ctx.Done(), dst: e}
			if fail := s.fill(ctx, src, "copy"); fail != nil {
				return s.stuck, fail
			}
			in := appInFile{schema: db.schema, fp: s.fp, path: db.path, now: db.clock}
			if stuck, fail := in.run(ctx, e, db.restored, callbackRestored); fail != nil {
				return stuck, fail
			}
			return false, in.read(ctx, e, fn)
		})
	})
}

// planOf is what a restore of tx's file would do, or its refusal.
func (db *DB) planOf(tx *bbolt.Tx) (*plan, error) {
	stored, raw, err := checkLibrary(tx, db.schema)
	if err != nil {
		return nil, err
	}
	if _, err := db.key.of(tx); err != nil {
		return nil, err
	}
	return compare(stored, raw, db.schema)
}

// inNewFile calls fn with a new, empty file name in root, for its owner
// alone, and closes it. fn reports whether the engine is stuck, so that its
// close would wait forever.
func (db *DB) inNewFile(root dirRoot, name string, fn func(e *bbolt.DB) (stuck bool, err error)) error {
	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(fileCopy, root.path(name), err)
	}
	if err = ownerOnly(db.writer.logger, f); err != nil {
		closeDescriptor(f)
		return fileError(fileCopy, root.path(name), err)
	}
	e, err := startEngine(f, false, db.writer.logger)
	if err != nil {
		return outOfSpace(err, "copy", root, 0)
	}
	e.AllocSize = 0 // a copy never grows again
	stuck, err := fn(e)
	if stuck {
		releaseEngineFile(f)
		return err
	}
	if cerr := engineClose(e.Close); err == nil && cerr != nil {
		err = fmt.Errorf("%w: %w", errCloseFailed, cerr)
	}
	return err
}

// openLook opens the store file at path read-only for a look into it.
func openLook(ctx context.Context, path string, lg *slog.Logger) (*bbolt.DB, error) {
	abs, err := storePath(path, false)
	if err != nil {
		return nil, err
	}
	dir, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fileError(fileData, abs, err)
	}
	defer func() { _ = dir.Close() }()
	return openSource(ctx, dir, filepath.Base(abs), lg)
}

// openSource opens the store file name in dir read-only, its pages and
// layout checked.
func openSource(ctx context.Context, dir *os.Root, name string, lg *slog.Logger) (*bbolt.DB, error) {
	f, err := openDataFile(dir, name, os.O_RDONLY, lg)
	if err != nil {
		return nil, err
	}
	if err := checkReadOnly(ctx, f); err != nil {
		closeDescriptor(f)
		return nil, err
	}
	return startEngine(f, true, lg)
}

// quiet is for a look into a file that serves nothing.
var quiet = slog.New(slog.DiscardHandler)

func look(ctx context.Context, path string) (c StoreContents, err error) {
	if !hostLittleEndian() {
		return StoreContents{}, errBigEndian
	}
	e, err := openLook(ctx, path, quiet)
	if err != nil {
		return StoreContents{}, err
	}
	defer func() { _ = engineClose(e.Close) }()
	return c, readLibrary(e, func(tx *bbolt.Tx) (err error) { c, err = contentsOf(ctx, tx); return err })
}

// markOf answers the copy mark of tx's file, nil for a store in use.
func markOf(tx *bbolt.Tx) (*copyMark, error) {
	v, err := libraryRecord(tx, copyKeyName)
	if v == nil {
		return nil, err
	}
	m := &copyMark{}
	if json.Unmarshal(v, m) != nil {
		return nil, &CorruptError{Namespace: libraryName, What: corruptRecord}
	}
	return m, nil
}

func contentsOf(ctx context.Context, tx *bbolt.Tx) (StoreContents, error) {
	c := StoreContents{Schema: string(tx.Bucket(libraryBucket).Get(schemaKeyName)), Tables: []TableContents{}}
	mark, err := markOf(tx)
	if err != nil {
		return c, err
	}
	if mark != nil {
		c.Copy, c.Made, c.App = true, mark.Made, mark.App
	}
	forms, _, err := storedForms(tx, &Schema{})
	if err != nil {
		return c, err
	}
	left := map[string]bool{}
	if mark != nil {
		for _, ns := range toFill(tx) {
			left[ns] = true
		}
	}
	names := tx.Bucket(libraryBucket).Bucket(tablesBucket).Cursor()
	for id, _ := names.First(); id != nil; id, _ = names.Next() {
		f := forms[string(id)]
		t := TableContents{ID: string(id), Group: f.Group, Form: f.Form, LeftOut: left[f.Group]}
		if err := t.count(ctx, tx.Bucket([]byte(f.Group)).Bucket(id), f, mark != nil); err != nil {
			return c, err
		}
		c.Tables = append(c.Tables, t)
	}
	return c, nil
}

// count reads the table b, described by f, whole; bare is a copy, which has no
// lists and no totals.
func (t *TableContents) count(ctx context.Context, b *bbolt.Bucket, f *tableForm, bare bool) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	rows := b.Bucket(rowsBucket)
	if rows == nil {
		return &CorruptError{Namespace: f.GroupName, Table: f.Name, What: corruptMissing}
	}
	d := &tableDef{id: t.ID}
	cur := rows.Cursor()
	for k, v := cur.First(); k != nil; k, v = cur.Next() {
		t.Records++
		if t.Records%1000 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := d.unseal(k, v); err != nil {
			t.Damaged++
		}
	}
	if bare {
		return nil
	}
	for _, lists := range []map[string]string{f.Unique, f.Lists} {
		for _, name := range slices.Sorted(maps.Keys(lists)) {
			if !soundList(b, name, hasKey(f.Unique, name)) {
				t.BadLists = append(t.BadLists, name)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Counters)) {
		if cb := b.Bucket(countersBucket); cb == nil || !soundTotal(d, name, cb) {
			t.BadLists = append(t.BadLists, name)
		}
	}
	return nil
}

func soundTotal(d *tableDef, name string, cb *bbolt.Bucket) bool {
	_, err := unsealed(d.countersID(), []byte(name), cb.Get([]byte(name)))
	return err == nil
}

func hasKey(m map[string]string, key string) bool { _, ok := m[key]; return ok }

// soundList reports whether the index name of a table is in order and every
// entry names a record that is there. Whether the record still belongs under
// that key only the program's own function can tell.
func soundList(table *bbolt.Bucket, name string, unique bool) bool {
	list, rows := table.Bucket([]byte("i:"+name)), table.Bucket(rowsBucket)
	if list == nil {
		return false
	}
	var last []byte
	c := list.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		rowKey, ok := uniqueRowKey(v)
		if !unique {
			_, rowKey, ok = splitNonUnique(k)
		}
		if !ok || last != nil && bytes.Compare(k, last) <= 0 {
			return false
		}
		if at, _ := rows.Cursor().Seek(rowKey); !bytes.Equal(at, rowKey) {
			return false
		}
		last = bytes.Clone(k)
	}
	return true
}
