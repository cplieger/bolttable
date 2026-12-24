package bolttable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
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
	root, base, part := dataDir(dir), filepath.Base(abs), filepath.Base(abs)+".part"
	if _, err := root.Lstat(base); err == nil {
		return StoreContents{}, fileError(fileCopy, abs, fs.ErrExist)
	}
	if err := root.Remove(part); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return StoreContents{}, fileError(fileCopy, root.path(part), err)
	}
	defer func() { _ = root.Remove(part) }()
	if err := db.writeCopy(ctx, root, part); err != nil {
		return StoreContents{}, err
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

// writeCopy writes the copy as the new file name in root.
func (db *DB) writeCopy(ctx context.Context, root dirRoot, name string) (err error) {
	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(fileCopy, root.path(name), err)
	}
	if err := ownerOnly(db.writer.logger, f); err != nil {
		closeDescriptor(f)
		return fileError(fileCopy, root.path(name), err)
	}
	e, err := startEngine(f, false, db.writer.logger)
	if err != nil {
		return err
	}
	var s *secondFile
	defer func() {
		if s != nil && s.stuck {
			releaseEngineFile(f)
			return
		}
		if cerr := engineClose(e.Close); err == nil && cerr != nil {
			err = fmt.Errorf("%w: %w", errCloseFailed, cerr)
		}
	}()
	read, err := db.begin(false)
	if err != nil {
		return db.beginFailure("begin the copy's read", err)
	}
	defer func() { _ = read.Rollback() }()
	s = &secondFile{
		p: &plan{emptied: map[*Namespace]string{}}, schema: db.schema, read: read, work: root, fp: db.fp, bare: true, keyID: string(read.Bucket(libraryBucket).Get(keyIDName)),
		mark: &copyMark{Made: time.Now().UTC().Truncate(time.Second), App: db.app}, w: &copyWriter{done: ctx.Done(), dst: e},
	}
	err = guardFault("copy", func() (err error) { _, s.p.forms, err = storedForms(read, db.schema); return err })
	if err != nil {
		return err
	}
	for _, ns := range db.schema.namespaces {
		switch {
		case ns.clearable:
			s.p.emptied[ns] = "it can be fetched again, so the copy leaves it out"
		case ns.notCopied:
			s.p.emptied[ns] = "the app keeps it out of copies"
		}
	}
	return s.fill(ctx, db.engine, "copy")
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
	if _, err := checkReadOnly(ctx, f); err != nil {
		closeDescriptor(f)
		return nil, err
	}
	return startEngine(f, true, lg)
}

// quiet is for a look into a file that serves nothing.
var quiet = slog.New(slog.DiscardHandler)

func look(ctx context.Context, path string) (c StoreContents, err error) {
	e, err := openLook(ctx, path, quiet)
	if err != nil {
		return StoreContents{}, err
	}
	defer func() { _ = engineClose(e.Close) }()
	return c, readLibrary(e, func(tx *bbolt.Tx) (err error) { c, err = contentsOf(ctx, tx); return err })
}

// markOf answers the copy mark of tx's file, nil for a store in use.
func markOf(tx *bbolt.Tx) (*copyMark, error) {
	v := tx.Bucket(libraryBucket).Get(copyKeyName)
	if v == nil {
		return nil, nil //nolint:nilnil // no mark is an ordinary answer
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
		d := &tableDef{id: t.ID}
		rows := tx.Bucket([]byte(f.Group)).Bucket(id).Bucket(rowsBucket)
		if rows == nil {
			return c, &CorruptError{Namespace: f.GroupName, Table: f.Name, What: corruptMissing}
		}
		cur := rows.Cursor()
		for k, v := cur.First(); k != nil; k, v = cur.Next() {
			if t.Records++; t.Records%1000 == 0 && ctx.Err() != nil {
				return c, ctx.Err()
			}
			if _, err := d.unseal(k, v); err != nil {
				t.Damaged++
			}
		}
		c.Tables = append(c.Tables, t)
	}
	return c, nil
}
