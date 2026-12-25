package bolttable

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"go.etcd.io/bbolt"
)

// The names in the private directory of a copy laid ready and of what is
// known about the last restore.
const (
	restoreData = "restore.db"
	restoreNote = "restore.json"
)

// PlaceRestore checks the copy at from and lays it ready: the next open
// brings it into the build's form and puts it in the store's place, the
// present file staying as Report.Copy. So the app calls it and restarts. A
// copy that is damaged, of another kind of file or of a newer build is
// refused, and nothing is laid ready.
func (db *DB) PlaceRestore(ctx context.Context, from string) (StoreContents, error) {
	h, ok := db.admit(holdCopy)
	if !ok {
		return StoreContents{}, closedError(db.name)
	}
	defer db.leave(h)
	db.restoring.Lock()
	defer db.restoring.Unlock()
	return placeRestore(ctx, db.lock, from, db.schema)
}

// CancelRestore takes back a copy laid ready, and answers whether there was
// one.
func (db *DB) CancelRestore() (bool, error) {
	db.restoring.Lock()
	defer db.restoring.Unlock()
	was := false
	err := db.lock.private(func(p *privateDir) error {
		r, err := readRestore(p)
		if err != nil || r == nil || r.State != RestoreWaiting {
			return err
		}
		was = true
		return p.endRestore(nil)
	})
	return was, err
}

// LastRestore answers the restore that waits, or how the last one ended; nil
// when there was none.
func (db *DB) LastRestore() (*RestoreInfo, error) {
	db.restoring.Lock()
	defer db.restoring.Unlock()
	var r *RestoreInfo
	err := db.lock.private(func(p *privateDir) (err error) { r, err = readRestore(p); return err })
	return r, err
}

// Restore puts the copy at from in the place of the store at path while no
// program has it open, or makes the store from it when there is none. It is
// PlaceRestore, an open and a close.
func Restore(ctx context.Context, path, from string, s *Schema, o Options) (Report, error) { //nolint:gocritic // hugeParam: Options by value, as Open takes it
	o, err := admitOpen(s, &o)
	if err != nil {
		return Report{}, err
	}
	if o.Lock == nil {
		if o.Lock, err = TryLockPath(path); err != nil {
			return Report{}, err
		}
		defer func() { _ = o.Lock.Release() }()
	}
	if _, err = placeRestore(ctx, o.Lock, from, s); err != nil {
		return Report{}, err
	}
	db, err := Open(ctx, path, s, o)
	if err != nil {
		return Report{}, err
	}
	r, err := db.Report(ctx)
	if cerr := db.Close(context.WithoutCancel(ctx)); err == nil {
		err = cerr
	}
	if err == nil && r.Restore != nil && r.Restore.State != RestoreDone {
		err = fmt.Errorf("the copy is not in the store's place: %w", cmp.Or(r.Restore.err, ErrUpgradeBlocked))
	}
	return r, err
}

// GoBack puts the newest file from before an update in the place of the store
// at path, for the program that wrote it, while no program has the store
// open. It passes over what restores replaced. What was written since the
// update is not in it; the present file stays among the older ones. It
// answers the file it took. lock may be nil.
func GoBack(ctx context.Context, path string, lock *Lock) (c Copy, err error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	if lock == nil {
		if lock, err = TryLockPath(path); err != nil {
			return Copy{}, err
		}
		defer func() { _ = lock.Release() }()
	}
	if fail := lock.adopt(lock.path); fail != nil {
		return Copy{}, fail
	}
	defer lock.unadopt()
	lg := quiet
	err = lock.private(func(p *privateDir) error {
		op := &opening{ctx: ctx, abs: lock.path, base: filepath.Base(lock.path), lock: lock, priv: p, logger: lg, marked: true}
		if err = op.dropAlias(); err != nil && !errors.Is(err, fs.ErrNotExist) { // an update that a kill ended before its rename
			return err
		}
		all, fail := listCopies(lock.path)
		if fail != nil {
			return fail
		}
		i := slices.IndexFunc(all, func(c Copy) bool { return !c.Replaced })
		if i < 0 {
			return fileError(fileCopy, p.copies.path("."), fmt.Errorf("no file from before an update: %w", fs.ErrNotExist))
		}
		c = all[i]
		name := freshWorkName("back")
		defer func() { _ = p.work.Remove(name) }()
		if fail := copyBytes(ctx, p.copies, filepath.Base(c.Path), p.work, name); fail != nil {
			return fail
		}
		if fail := markCopy(ctx, p.work, name, lock, lg); fail != nil {
			return fail
		}
		if _, fail := op.swapIn(name); fail != nil {
			return fail
		}
		_ = prune(p.copies, time.Now()) // the next update tries again
		return nil
	})
	return c, err
}

// markCopy writes the copy mark into the store file name in work, so the
// program that opens it calls its Options.Restored, as for any copy, and the
// numbers the live file of l has given out, so none is given out twice.
func markCopy(ctx context.Context, work dirRoot, name string, l *Lock, lg *slog.Logger) (err error) {
	f, err := openDataFile(work.Root, name, os.O_RDWR, lg)
	if err != nil {
		return err
	}
	if _, err = validate(f); err != nil {
		closeDescriptor(f)
		return err
	}
	e, err := startEngine(f, false, lg)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := engineClose(e.Close); err == nil {
			err = cerr
		}
	}()
	given := map[string]uint64{}
	if live, err := openSource(ctx, l.anchor, filepath.Base(l.path), lg); err == nil { // else it is lost or damaged
		_ = readLibrary(live, func(tx *bbolt.Tx) error {
			return eachRows(tx, func(id string, rows *bbolt.Bucket) error { given[id] = rows.Sequence(); return nil })
		})
		_ = engineClose(live.Close)
	}
	return e.Update(func(tx *bbolt.Tx) error {
		if err := eachRows(tx, func(id string, rows *bbolt.Bucket) error { return rows.SetSequence(max(rows.Sequence(), given[id])) }); err != nil {
			return err
		}
		mark := copyMark{Made: time.Now().UTC().Truncate(time.Second), Back: true}.encode()
		return tx.Bucket(libraryBucket).Put(copyKeyName, sealed(libraryName, copyKeyName, mark))
	})
}

// eachRows calls fn with the rows of every table tx's file describes.
func eachRows(tx *bbolt.Tx, fn func(id string, rows *bbolt.Bucket) error) error {
	forms, _, err := storedForms(tx, &Schema{})
	for id, f := range forms {
		if rows := tx.Bucket([]byte(f.Group)).Bucket([]byte(id)).Bucket(rowsBucket); rows != nil && err == nil {
			err = fn(id, rows)
		}
	}
	return err
}

func placeRestore(ctx context.Context, l *Lock, from string, s *Schema) (c StoreContents, err error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	abs, err := storePath(from, false)
	if err != nil {
		return c, err
	}
	e, err := openLook(ctx, abs, quiet)
	if err != nil {
		return c, err
	}
	err = readLibrary(e, func(tx *bbolt.Tx) error {
		stored, raw, fail := checkLibrary(tx, s)
		if fail == nil {
			_, fail = compare(stored, raw, s)
		}
		if fail == nil {
			c, fail = contentsOf(ctx, tx)
		}
		return fail
	})
	_ = engineClose(e.Close)
	if err != nil {
		return c, err
	}
	if n := c.Damaged(); n > 0 {
		return c, fmt.Errorf("%w: %s holds %s", ErrCorrupt, abs, plural(n, "damaged record"))
	}
	return c, l.private(func(p *privateDir) error {
		dir, err := os.OpenRoot(filepath.Dir(abs))
		if err != nil {
			return fileError(fileCopy, abs, err)
		}
		defer func() { _ = dir.Close() }()
		name := freshWorkName("restore")
		defer func() { _ = p.work.Remove(name) }()
		if err := copyBytes(ctx, dataDir(dir), filepath.Base(abs), p.work, name); err != nil {
			return err
		}
		if err := p.remove(restoreNote); err != nil { // a note never tells of another copy than the one that lies there
			return err
		}
		if err := p.root.Rename(filepath.Join(workDir, name), restoreData); err != nil {
			return fileError(fileCopy, p.root.path(restoreData), err)
		}
		return p.note(&RestoreInfo{State: RestoreWaiting, From: abs, Placed: time.Now().UTC().Truncate(time.Second)})
	})
}

// copyBytes copies the file name of from into the new, synced file to of
// into.
func copyBytes(ctx context.Context, from dirRoot, name string, into dirRoot, to string) (err error) {
	in, err := from.Open(name)
	if err != nil {
		return fileError(fileCopy, from.path(name), err)
	}
	defer func() { _ = in.Close() }()
	out, err := into.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(fileCopy, into.path(to), err)
	}
	_, err = io.Copy(out, untilDone{ctx, in})
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil && ctx.Err() == nil {
		return outOfSpace(fileError(fileCopy, into.path(to), err), "copy", into, 0)
	}
	return err
}

// untilDone is a reader that ends with its context.
type untilDone struct {
	ctx context.Context //nolint:containedctx // it lives for one copy
	r   io.Reader
}

func (u untilDone) Read(b []byte) (int, error) {
	if err := u.ctx.Err(); err != nil {
		return 0, err
	}
	return u.r.Read(b)
}

// private runs fn over the opened private directory of l's path.
func (l *Lock) private(fn func(p *privateDir) error) error {
	p, err := openPrivateDir(l.anchor, filepath.Base(l.path))
	if err != nil {
		return err
	}
	err = fn(p)
	if cerr := p.close(); err == nil && cerr != nil {
		err = fileError(filePrivateDir, p.root.path("."), cerr)
	}
	return err
}

// readRestore reads what is known of the last restore, nil for none.
func readRestore(p *privateDir) (*RestoreInfo, error) {
	b, err := p.root.ReadFile(restoreNote)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil //nolint:nilnil // no restore is an ordinary answer
	}
	if err != nil {
		return nil, fileError(fileCopy, p.root.path(restoreNote), err)
	}
	r := &RestoreInfo{}
	if json.Unmarshal(b, r) != nil { // it must not keep the store from opening
		return &RestoreInfo{State: RestoreFailed, Problem: "the note of the last restore is damaged; a copy laid ready since was not used"}, nil
	}
	return r, nil
}

// note writes r as what is known of the last restore, durably.
func (p *privateDir) note(r *RestoreInfo) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	name := freshWorkName("note")
	f, err := p.work.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err == nil {
		if _, err = f.Write(append(b, '\n')); err == nil {
			err = f.Sync()
		}
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}
	if err == nil {
		err = p.root.Rename(filepath.Join(workDir, name), restoreNote)
	}
	if err != nil {
		return fileError(fileCopy, p.root.path(restoreNote), err)
	}
	return syncDir(p.root)
}

// endRestore notes r, or forgets the restore for a nil r, and then removes the
// copy laid ready: in this order a power cut never makes a restore that was
// done look like one that failed. On a full disk the copy goes first, which
// may be what fills it; a note that has no room even then is left out, since a
// full disk must not keep the store from opening.
func (p *privateDir) endRestore(r *RestoreInfo) error {
	if r != nil {
		err := p.note(r)
		if diskFull(err) {
			if err = p.remove(restoreData); err == nil && p.note(r) != nil {
				r = nil
			}
		}
		if err != nil {
			return err
		}
	}
	if r == nil {
		if err := p.remove(restoreNote); err != nil {
			return err
		}
	}
	return p.remove(restoreData)
}

// remove removes the file name of p, if it is there, durably.
func (p *privateDir) remove(name string) error {
	if err := p.root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fileError(fileCopy, p.root.path(name), err)
	}
	return syncDir(p.root)
}

// waitingRestore answers the restore this open is to apply, nil for none. One
// that waited too long is noted as expired.
func (op *opening) waitingRestore() (*RestoreInfo, error) {
	r, err := readRestore(op.priv)
	if err != nil {
		return nil, err
	}
	op.restore = r
	if op.opts.rewrite != nil { // it takes a waiting copy back with the older files
		return nil, nil //nolint:nilnil // nothing to apply
	}
	if r == nil || r.State != RestoreWaiting {
		if _, err := op.priv.root.Lstat(restoreData); err == nil { // a power cut left it
			return nil, op.priv.remove(restoreData)
		}
		return nil, nil //nolint:nilnil // nothing waits
	}
	if age := time.Since(r.Placed); age > restoreWait || age < -time.Minute {
		r.State, r.Problem = RestoreExpired, "no start came within 15 minutes; lay the copy ready again"
		return nil, op.priv.endRestore(r)
	}
	return r, nil
}

// restored runs the open with the waiting copy as the source of the second
// file. When the copy cannot be used the store opens as it was, and
// RestoreInfo says why.
func (op *opening) restored(r *RestoreInfo) error {
	live := op.existing()
	if live != nil && (errors.Is(live, ErrLocked) || op.ctx.Err() != nil) {
		return live
	}
	src, err := openSource(op.ctx, op.priv.root.Root, restoreData, op.logger)
	if err == nil {
		op.source = src
		err = op.planningRead()
		_ = engineClose(src.Close)
		op.source = nil
	}
	if err != nil && (op.ctx.Err() != nil || op.renamed) {
		return err // it still waits; after the rename op.engine is the replaced file, which nobody may write any more
	}
	r.State, r.Ended = RestoreDone, time.Now().UTC().Truncate(time.Second)
	if err != nil {
		r.State, r.Problem, r.err = RestoreFailed, err.Error(), err
	}
	if nerr := op.priv.endRestore(r); nerr != nil {
		return errors.Join(err, nerr)
	}
	switch {
	case err == nil:
		return nil
	case live != nil:
		return errors.Join(err, live)
	}
	return op.planningRead()
}

// runInSecond calls fn, the app's part of a restore or a Rewrite, in one save
// of the second file e.
func (op *opening) runInSecond(e *bbolt.DB, fn func(context.Context, *Tx) error, kind string) (err error) {
	op.stuck, err = appInFile{schema: op.schema, fp: op.fp, path: op.abs, now: op.opts.Now}.run(op.ctx, e, fn, kind)
	return err
}

// appInFile runs the app's functions in a file no handle has open yet.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type appInFile struct {
	schema *Schema
	fp     fingerprintKey
	path   string // the store's, which such a function cannot open
	now    func() time.Time
}

// read calls fn in one read of e.
func (a appInFile) read(ctx context.Context, e *bbolt.DB, fn func(*ReadTx) error) error {
	tx, err := beginEngine(e, false)
	if err != nil {
		return engineFault("begin the read for the app's function", err)
	}
	defer func() { _ = tx.Rollback() }()
	r := newReadTx(mark(ctx, marker{open: &handle{}, path: a.path, kind: markRead}), tx, a.schema)
	defer r.end()
	r.fp, r.now = a.fp, a.now()
	return fn(r)
}

// run calls fn, nil for none, in one save of e. stuck reports that the
// engine's rollback panicked, so that e's close would wait forever.
func (a appInFile) run(ctx context.Context, e *bbolt.DB, fn func(context.Context, *Tx) error, kind string) (stuck bool, err error) {
	if fn == nil {
		return false, nil
	}
	tx, err := beginEngine(e, true)
	if err != nil {
		return false, engineFault("begin the save of the app's function", err)
	}
	p := &physical{tx: tx, panicked: func(*PanicError) { stuck = true }}
	defer p.rollback()
	t := newTx(mark(ctx, marker{open: &handle{}, path: a.path}), p, a.schema)
	t.read.fp, t.read.now = a.fp, time.Now()
	if a.now != nil {
		t.read.now = a.now()
	}
	var ferr error
	pe := catch(func() { ferr = fn(t.Context(), t) })
	t.read.end()
	if pe != nil {
		ferr = pe
	}
	if err := t.answer(ferr); err != nil {
		return stuck, &CallbackError{Kind: kind, Name: a.schema.name, Err: err}
	}
	if _, err := commitEngine(tx); err != nil {
		return stuck, fmt.Errorf("%w: %w", ErrCommit, err)
	}
	p.ended = true
	return stuck, nil
}
