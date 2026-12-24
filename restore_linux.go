package bolttable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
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
	h, ok := db.admit(ctx, HolderCopy)
	if !ok {
		return StoreContents{}, closedError(db.name)
	}
	defer db.leave(h)
	db.restoring.Lock()
	defer db.restoring.Unlock()
	return placeRestore(ctx, db.lock, from, db.schema, db.writer.logger)
}

// CancelRestore takes back a copy laid ready, and answers whether there was
// one.
func (db *DB) CancelRestore() (bool, error) {
	db.restoring.Lock()
	defer db.restoring.Unlock()
	was := false
	err := db.lock.private(db.writer.logger, func(p *privateDir) error {
		r, err := readRestore(p)
		if err != nil || r == nil || r.State != RestoreWaiting {
			return err
		}
		was = true
		return p.endRestore(nil, db.writer.logger)
	})
	return was, err
}

// LastRestore answers the restore that waits, or how the last one ended; nil
// when there was none.
func (db *DB) LastRestore() (*RestoreInfo, error) {
	db.restoring.Lock()
	defer db.restoring.Unlock()
	var r *RestoreInfo
	err := db.lock.private(db.writer.logger, func(p *privateDir) (err error) { r, err = readRestore(p); return err })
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
		if o.Lock, err = TryLockPath(path, o.Logger); err != nil {
			return Report{}, err
		}
		defer func() { _ = o.Lock.Release() }()
	}
	if _, err := placeRestore(ctx, o.Lock, from, s, openLogger(o.Logger, o.Name)); err != nil {
		return Report{}, err
	}
	db, err := Open(ctx, path, s, o)
	if err != nil {
		return Report{}, err
	}
	r, err := db.Report(ctx)
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if cerr := db.Close(end); err == nil {
		err = cerr
	}
	if err == nil && r.Restore != nil && r.Restore.State != RestoreDone {
		err = fmt.Errorf("%w: %s", ErrUpgradeBlocked, r.Restore.Problem)
	}
	return r, err
}

// GoBack puts the newest file from before an update in the place of the store
// at path, for the program that wrote it, while no program has the store
// open. What was written since the update is not in it; the present file
// stays as the newest copy. It answers the copy it took.
func GoBack(ctx context.Context, path string, lock *Lock) (c Copy, err error) {
	if lock == nil {
		if lock, err = TryLockPath(path, nil); err != nil {
			return Copy{}, err
		}
		defer func() { _ = lock.Release() }()
	}
	if err := lock.adopt(lock.path); err != nil {
		return Copy{}, err
	}
	defer lock.unadopt()
	lg := lock.logger
	err = lock.private(lg, func(p *privateDir) error {
		all, err := listCopies(lock.path, quiet)
		if err != nil {
			return err
		}
		if len(all) == 0 {
			return fileError(FileCopy, p.copies.path("."), fmt.Errorf("no file from before an update: %w", fs.ErrNotExist))
		}
		c = all[0]
		name := freshWorkName("back")
		defer func() { _ = p.work.Remove(name) }()
		if err := copyBytes(ctx, p.copies, filepath.Base(c.Path), p.work, name); err != nil {
			return err
		}
		if err := markCopy(p.work, name, lg); err != nil {
			return err
		}
		op := &opening{ctx: ctx, abs: lock.path, base: filepath.Base(lock.path), lock: lock, priv: p, logger: lg}
		_, err = op.swapIn(name)
		return err
	})
	return c, err
}

// markCopy writes the copy mark into the store file name in work, so the
// program that opens it calls its Options.Restored, as for any copy.
func markCopy(work dirRoot, name string, lg *slog.Logger) (err error) {
	f, _, err := openDataFile(work.Root, name, os.O_RDWR, lg)
	if err != nil {
		return err
	}
	if _, err := validate(f); err != nil {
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
	return e.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(libraryBucket).Put(copyKeyName, copyMark{Made: time.Now().UTC().Truncate(time.Second)}.encode())
	})
}

func placeRestore(ctx context.Context, l *Lock, from string, s *Schema, lg *slog.Logger) (c StoreContents, err error) {
	abs, err := storePath(from, false)
	if err != nil {
		return c, err
	}
	e, err := openLook(ctx, abs, quiet)
	if err != nil {
		return c, err
	}
	err = readLibrary(e, func(tx *bbolt.Tx) error {
		stored, raw, err := checkLibrary(tx, s)
		if err == nil {
			_, err = compare(stored, raw, s)
		}
		if err == nil {
			c, err = contentsOf(ctx, tx)
		}
		return err
	})
	_ = engineClose(e.Close)
	if err != nil {
		return c, err
	}
	if n := c.Damaged(); n > 0 {
		return c, fmt.Errorf("%w: %s holds %s", ErrCorrupt, abs, plural(n, "damaged record"))
	}
	return c, l.private(lg, func(p *privateDir) error {
		dir, err := os.OpenRoot(filepath.Dir(abs))
		if err != nil {
			return fileError(FileCopy, abs, err)
		}
		defer func() { _ = dir.Close() }()
		name := freshWorkName("restore")
		defer func() { _ = p.work.Remove(name) }()
		if err := copyBytes(ctx, dataDir(dir), filepath.Base(abs), p.work, name); err != nil {
			return err
		}
		if err := p.root.Rename(filepath.Join(workDir, name), restoreData); err != nil {
			return fileError(FileCopy, p.root.path(restoreData), err)
		}
		return p.note(&RestoreInfo{State: RestoreWaiting, From: abs, Placed: time.Now().UTC().Truncate(time.Second)}, lg)
	})
}

// copyBytes copies the file name of from into the new, synced file to of
// into.
func copyBytes(ctx context.Context, from dirRoot, name string, into dirRoot, to string) (err error) {
	in, err := from.Open(name)
	if err != nil {
		return fileError(FileCopy, from.path(name), err)
	}
	defer func() { _ = in.Close() }()
	out, err := into.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(FileCopy, into.path(to), err)
	}
	_, err = io.Copy(out, untilDone{ctx, in})
	if err == nil {
		err = out.Sync()
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil && ctx.Err() == nil {
		return outOfSpace(fileError(FileCopy, into.path(to), err), "copy", into, 0)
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
func (l *Lock) private(lg *slog.Logger, fn func(p *privateDir) error) error {
	p, err := openPrivateDir(l.anchor, filepath.Base(l.path), lg)
	if err != nil {
		return err
	}
	err = fn(p)
	if cerr := p.close(); err == nil && cerr != nil {
		err = fileError(FilePrivateDir, p.root.path("."), cerr)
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
		return nil, fileError(FileCopy, p.root.path(restoreNote), err)
	}
	r := &RestoreInfo{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, fileError(FileCopy, p.root.path(restoreNote), err)
	}
	return r, nil
}

// note writes r as what is known of the last restore, durably.
func (p *privateDir) note(r *RestoreInfo, lg *slog.Logger) error {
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
		return fileError(FileCopy, p.root.path(restoreNote), err)
	}
	return syncDir(p.root, lg)
}

// endRestore notes r, or forgets the restore for a nil r, and then removes the
// copy laid ready: in this order a power cut never makes a restore that was
// done look like one that failed.
func (p *privateDir) endRestore(r *RestoreInfo, lg *slog.Logger) error {
	if r != nil {
		if err := p.note(r, lg); err != nil {
			return err
		}
	} else {
		if err := p.root.Remove(restoreNote); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fileError(FileCopy, p.root.path(restoreNote), err)
		}
		if err := syncDir(p.root, lg); err != nil {
			return err
		}
	}
	if err := p.root.Remove(restoreData); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fileError(FileCopy, p.root.path(restoreData), err)
	}
	return syncDir(p.root, lg)
}

// waitingRestore answers the restore this open is to apply, nil for none. One
// that waited too long is noted as expired.
func (op *opening) waitingRestore() (*RestoreInfo, error) {
	r, err := readRestore(op.priv)
	if err != nil {
		return nil, err
	}
	op.restore = r
	if r == nil || r.State != RestoreWaiting {
		if err := op.priv.root.Remove(restoreData); err != nil && !errors.Is(err, fs.ErrNotExist) { // a power cut left it
			return nil, fileError(FileCopy, op.priv.root.path(restoreData), err)
		}
		return nil, nil //nolint:nilnil // nothing waits
	}
	if age := time.Since(r.Placed); age > restoreWait || age < -time.Minute {
		r.State, r.Problem = RestoreExpired, "no start came within 15 minutes; lay the copy ready again"
		return nil, op.priv.endRestore(r, op.logger)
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
	if op.ctx.Err() != nil && err != nil {
		return err // it still waits
	}
	r.State, r.Ended = RestoreDone, time.Now().UTC().Truncate(time.Second)
	if err != nil {
		r.State, r.Problem = RestoreFailed, err.Error()
	}
	if nerr := op.priv.endRestore(r, op.logger); nerr != nil {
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

// runRestored calls Options.Restored in one save of e, the second file made
// from a copy.
func (op *opening) runRestored(e *bbolt.DB) error {
	if op.opts.Restored == nil {
		return nil
	}
	tx, err := beginEngine(e, true)
	if err != nil {
		return engineFault("begin the restored file's save", err)
	}
	p := &physical{tx: tx, panicked: func(*PanicError) { op.stuck = true }}
	defer p.rollback()
	t := newTx(mark(op.ctx, marker{open: &handle{}, path: op.abs}), p, op.schema)
	t.read.fp = op.fp
	var ferr error
	pe := catch(func() { ferr = op.opts.Restored(t.Context(), t) })
	t.read.end()
	if pe != nil {
		ferr = pe
	}
	if err := t.answer(ferr); err != nil {
		return &CallbackError{Kind: CallbackRestored, Name: op.schema.name, Err: err}
	}
	if _, err := commitEngine(tx); err != nil {
		return fmt.Errorf("%w: %w", ErrCommit, err)
	}
	p.ended = true
	return nil
}
