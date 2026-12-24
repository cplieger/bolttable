package bolttable

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"

	"github.com/cplieger/go/filesafe"
	"go.etcd.io/bbolt"
	"golang.org/x/sys/unix"
)

// opening is one open's state while its file steps run: what it holds,
// released in reverse order when a step fails.
type opening struct {
	ctx     context.Context
	schema  *Schema
	logger  *slog.Logger
	lock    *Lock
	priv    *privateDir
	file    *os.File // the data or work file until the engine takes it
	engine  *bbolt.DB
	source  *bbolt.DB    // a copy that is being restored, read instead of engine
	restore *RestoreInfo // the last restore, this open's included
	marked  bool         // the file read is a copy
	ef      *os.File     // the descriptor the engine took
	ws      *writeState
	plan    *plan       // the planning read's
	reach   []PathReach // Report.Reach's entries
	abs     string
	base    string
	copy    string // the path of the copy the open took, if any
	opts    Options
	fp      fingerprintKey // the file's, which the planning step read
	damaged damagedFile
	stuck   bool   // the second file's engine cannot be closed: its rollback panicked
	renamed bool   // the second file stands in the live one's place
	isNew   bool   // the open makes the store
	kept    string // the damaged file's path under copies/, if any
	owned   bool
}

// openStore runs the open's file steps, or a new store's, then the planning
// read.
func openStore(ctx context.Context, path string, s *Schema, o *Options) (db *DB, err error) {
	abs, err := storePath(path, true)
	if err != nil {
		return nil, err
	}
	op := &opening{
		ctx: ctx, schema: s, opts: *o, abs: abs, base: filepath.Base(abs), logger: openLogger(o.Logger, o.Name),
		ws: newWriteState(o.faults),
	}
	opened := false
	defer func() {
		if err != nil || !opened {
			op.unwind()
		}
	}()
	err = op.lease()
	if err != nil {
		return nil, err
	}
	op.noteReach("lock", op.lock.leaseReach(op.logger))
	defer func() {
		if op.priv == nil {
			return
		}
		if cerr := op.priv.close(); err == nil && cerr != nil {
			db, err = nil, fileError(FilePrivateDir, op.priv.root.path("."), cerr)
		}
	}()
	err = op.privateDir()
	if err != nil {
		return nil, err
	}
	r, err := op.waitingRestore()
	switch {
	case err != nil:
	case r != nil:
		err = op.restored(r)
	default:
		if err = op.existing(); errors.Is(err, errNoFile) {
			err = op.create()
		}
		if err == nil {
			err = op.planningRead()
		}
	}
	if err != nil {
		return nil, err
	}
	opened = true
	return op.newDB(), nil
}

// newDB is the DB of the open op completed.
func (op *opening) newDB() *DB {
	o := &op.opts
	db := &DB{
		handle: newHandle(op.engine, op.schema, op.abs, o.Name), lock: op.lock, ownLock: op.owned, writer: newWriter(op.logger),
		hooks: hooks{onCommit: o.OnCommit, onPanic: o.OnCallbackPanic},
		app:   o.App, restore: op.restore, isNew: op.isNew, copy: op.copy, emptied: op.plan.emptiedIDs(), reach: op.reach, damaged: op.damaged.count, damagedFile: op.kept,
	}
	db.fp, db.ws, db.file = op.fp, op.ws, op.ef
	return db
}

// unwind closes what a failed open holds, in reverse order: the engine,
// which closes the descriptor it took, or the descriptor; the lease.
func (op *opening) unwind() {
	switch {
	case op.engine != nil && op.ws.abandoned.Load():
		releaseEngineFile(op.ef)
	case op.engine != nil:
		_ = engineClose(op.engine.Close)
	case op.file != nil:
		closeDescriptor(op.file)
	}
	if op.lock == nil {
		return
	}
	op.lock.unadopt()
	if op.owned {
		_ = op.lock.Release()
	}
}

// lease takes the lease through the anchor, or adopts Options.Lock.
func (op *opening) lease() error {
	l, owned, err := takeLease(op.ctx, op.abs, &op.opts, op.logger)
	if err != nil {
		return err
	}
	op.lock, op.owned = l, owned
	return step(op.ctx, "lease")
}

// noteReach records kind's reach in place of an earlier one.
func (op *opening) noteReach(kind string, reach *filesafe.Reach) {
	op.reach = slices.DeleteFunc(op.reach, func(r PathReach) bool { return r.PathKind == kind })
	if reach != nil {
		op.reach = append(op.reach, PathReach{PathKind: kind, Grant: grantOf(reach)})
	}
}

// privateDir creates or proves the private directory, work/ and copies/ and
// opens each as a root.
func (op *opening) privateDir() error {
	p, err := openPrivateDir(op.lock.anchor, op.base, op.logger)
	if err != nil {
		return err
	}
	op.priv = p
	op.noteReach("directory", p.reach)
	return step(op.ctx, "private-dir")
}

// existing opens and locks an existing data file, validates its pages
// and reads its layout, cleans the private directory, syncs the parent,
// makes the meta pages durable and opens the engine.
func (op *opening) existing() error {
	f, reach, err := openDataFile(op.lock.anchor, op.base, os.O_RDWR, op.logger)
	if errors.Is(err, fs.ErrNotExist) {
		return op.missing()
	}
	if err != nil {
		return err
	}
	op.file = f
	op.noteReach("data", reach)
	if err := lockData(f, true); err != nil {
		return err
	}
	if err := step(op.ctx, "data-file"); err != nil {
		return err
	}
	pages, verr := validate(f)
	if verr != nil {
		return verr
	}
	if err := step(op.ctx, "pages"); err != nil {
		return err
	}
	if err := op.priv.clean(op.logger); err != nil {
		return err
	}
	if err := op.dropAlias(); err != nil {
		return err
	}
	if err := step(op.ctx, "clean-up"); err != nil {
		return err
	}
	if err := syncDir(dataDir(op.lock.anchor), op.logger); err != nil {
		return err
	}
	if err := step(op.ctx, "parent-sync"); err != nil {
		return err
	}
	if err := durableMeta(f, pages); err != nil {
		return err
	}
	if err := step(op.ctx, "durable-meta"); err != nil {
		return err
	}
	return op.startEngine(f)
}

// The durable-meta step's page write and its sync, which tests replace
// to observe or fail the call itself.
var (
	metaWriteAt = (*os.File).WriteAt
	metaSync    = unix.Fdatasync
)

// durableMeta is the durable-meta step: it writes both meta pages back
// through f with the bytes validation read and syncs f, so the meta the
// engine will choose is on disk before it reuses a page an older meta
// references, whatever a failed writeback left in the page cache. A
// failure is a *FileError with FileData whose Err matches ErrCommit.
func durableMeta(f *os.File, pages *checkedPages) error {
	for _, m := range pages.metas {
		off := int64(m.off) //nolint:gosec // a meta page's offset lies inside the validated file
		if _, err := metaWriteAt(f, m.b, off); err != nil {
			return metaNotDurable(f, err)
		}
	}
	if err := metaSync(int(f.Fd())); err != nil {
		return metaNotDurable(f, err)
	}
	return nil
}

// metaNotDurable is the durable-meta step's refusal of the open.
func metaNotDurable(f *os.File, err error) error {
	return &FileError{Check: FileData, Path: f.Name(), step: "the meta pages are not durable", Err: fmt.Errorf("%w: make the meta pages durable: %w", ErrCommit, err)}
}

func (op *opening) startEngine(f *os.File) error {
	op.file = nil // startEngine owns f on every exit
	e, err := startEngine(f, false, op.logger)
	if err != nil {
		return err
	}
	op.engine, op.ef = e, f
	return step(op.ctx, "engine")
}

// errNoFile is existing's answer when there is neither a data file nor a
// copy of one.
var errNoFile = errors.New("no data file")

// missing answers what an open without a data file does: errNoFile, or a
// refusal when copies show that there was one.
func (op *opening) missing() error {
	copies, cerr := copyNames(op.priv.copies)
	if cerr != nil {
		return cerr
	}
	if len(copies) == 0 {
		return errNoFile
	}
	fe := fileError(FileData, op.abs, fs.ErrNotExist)
	fe.step = "it is gone and its copies are in " + op.priv.copies.path(".") + "; put one back, or remove them to begin anew"
	return fe
}

// create cleans the private directory under the lease alone, and builds the
// store in work/ to link it whole.
func (op *opening) create() error {
	op.isNew = true
	if err := op.priv.clean(op.logger); err != nil {
		return err
	}
	if err := step(op.ctx, "clean-up"); err != nil {
		return err
	}
	name := freshWorkName("new")
	linked := false
	defer func() {
		if !linked {
			_ = op.priv.work.Remove(name)
		}
	}()
	var err error
	linked, err = op.build(name)
	return err
}

// build creates, locks and initialises the work/ file name, runs the birth,
// links the file to the data path and unlinks the work/ name; linked
// reports whether the link was attempted, after which the work/ name is
// left for the next writable open's clean-up.
func (op *opening) build(name string) (linked bool, err error) {
	work := op.priv.work.path(name)
	f, err := op.priv.work.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return false, fileError(FilePrivateDir, work, err)
	}
	op.file = f
	reach, err := ownerOnly(op.logger, f, "data")
	if err != nil {
		return false, fileError(FilePrivateDir, work, err)
	}
	op.noteReach("data", reach)
	if err := lockData(f, true); err != nil {
		return false, err
	}
	if err := step(op.ctx, "work-file"); err != nil {
		return false, err
	}
	if err := op.startEngine(f); err != nil {
		return false, err
	}
	if err := op.birth(); err != nil {
		return false, err
	}
	if err := step(op.ctx, "birth"); err != nil {
		return false, err
	}
	from := filepath.Join(privateDirName(op.base), workDir, name)
	if err := linkNew(dataDir(op.lock.anchor), from, op.base, dataDir(op.lock.anchor), op.logger); err != nil {
		return true, err
	}
	if err := step(op.ctx, "link"); err != nil {
		return true, err
	}
	if err := unlinkWork(dataDir(op.lock.anchor), from, op.priv.work); err != nil {
		return true, err
	}
	return true, step(op.ctx, "unlink")
}

// birth runs the birth transaction, before any writer exists. A panic in
// its rollback abandons the engine, whose close would wait on the writer
// lock the panic left held.
func (op *opening) birth() (err error) {
	tx, err := beginEngine(op.engine, true)
	if err != nil {
		return engineFault("begin the birth transaction", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		if pe := rollbackEngine(tx); pe != nil {
			op.ws.abandoned.Store(true)
			err = errors.Join(err, pe)
		}
	}()
	if err := guardFault("birth records", func() error { return birth{schema: op.schema}.records(tx) }); err != nil {
		return err
	}
	if _, cerr := commitEngine(tx); cerr != nil {
		return fmt.Errorf("%w: the birth commit: %w", ErrCommit, cerr)
	}
	committed = true
	return nil
}

// planningRead is the open's planning step: the library bucket and
// the comparison in one read transaction, then the update.
func (op *opening) planningRead() error {
	var p *plan
	err := readLibrary(op.from(), func(tx *bbolt.Tx) error {
		stored, raw, err := checkLibrary(tx, op.schema)
		if err == nil {
			var m *copyMark
			m, err = markOf(tx)
			op.marked = m != nil || op.source != nil
		}
		if err == nil {
			op.fp = fileKey(tx)
			p, err = compare(stored, raw, op.schema)
		}
		return err
	})
	if err != nil {
		return err
	}
	if err := step(op.ctx, "library"); err != nil {
		return err
	}
	op.plan = p
	if p.rewrite || op.marked || op.opts.DropDamaged && !op.isNew {
		if err := op.update(p); err != nil {
			return upgradeFailed(err)
		}
	}
	return nil
}

// upgradeFailed is err, a failure of the open's copy or commit point,
// joined under ErrUpgrade; a context error stays the caller's own.
func upgradeFailed(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrUpgrade, err)
}

// readLibrary runs read in one read transaction of e. read calls no app
// code, the logger included, so its guards never class an app's panic as
// the file's.
func readLibrary(e *bbolt.DB, read func(tx *bbolt.Tx) error) error {
	tx, err := beginEngine(e, false)
	if err != nil {
		return engineFault("begin the planning read", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, err = guardRead(func() (struct{}, error) {
		return struct{}{}, guardFault("library read", func() error { return read(tx) })
	})
	return err
}

// validate is the page validation and layout read through the locked
// descriptor f, before anything is removed or rewritten.
func validate(f *os.File) (*checkedPages, error) {
	if descriptorHook != nil {
		descriptorHook("validated", f)
	}
	c, err := checkFile(f)
	if err != nil {
		return nil, err
	}
	layout, ok, err := c.layout()
	if err != nil {
		return nil, err
	}
	return c, checkLayout(layout, ok)
}

func checkFile(f *os.File) (*checkedPages, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, fileError(FileData, f.Name(), err)
	}
	return checkPages(f, fi.Size())
}

// openReadOnly applies the path rules, opens the anchor, then opens the
// data file and validates its pages and layout with a read-only
// descriptor under the shared engine lock.
func openReadOnly(ctx context.Context, path string, s *Schema, o ReadOptions) (*ReadDB, error) {
	abs, err := storePath(path, false)
	if err != nil {
		return nil, err
	}
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fileError(FileData, abs, err)
	}
	logger := openLogger(o.Logger, "")
	f, _, err := openDataFile(anchor, filepath.Base(abs), os.O_RDONLY, logger)
	_ = anchor.Close()
	if err != nil {
		return nil, err
	}
	if _, cerr := checkReadOnly(ctx, f); cerr != nil {
		closeDescriptor(f)
		return nil, cerr
	}
	e, err := startEngine(f, true, logger)
	if err != nil {
		return nil, err
	}
	return serveReadOnly(ctx, e, abs, s, logger)
}

// serveReadOnly reads the library of e, the read-only engine on path's
// file, and answers the ReadDB it serves; on every other way out, a log
// handler's panic included, it closes e.
func serveReadOnly(ctx context.Context, e *bbolt.DB, path string, s *Schema, logger *slog.Logger) (db *ReadDB, err error) {
	defer func() {
		if db == nil {
			_ = engineClose(e.Close)
		}
	}()
	if serr := step(ctx, "engine"); serr != nil {
		return nil, serr
	}
	var fp fingerprintKey
	err = readLibrary(e, func(tx *bbolt.Tx) error {
		stored, raw, cerr := checkLibrary(tx, s)
		if cerr != nil {
			return cerr
		}
		fp = fileKey(tx)
		p, cerr := compare(stored, raw, s)
		if cerr == nil && p.rewrite {
			cerr = fmt.Errorf("%w: a writable open of this build has to update the file first", ErrUpgradePending)
		}
		return cerr
	})
	if err != nil {
		return nil, err
	}
	if serr := step(ctx, "library"); serr != nil {
		return nil, serr
	}
	r := &ReadDB{handle: newHandle(e, s, path, "")}
	r.fp = fp
	return r, nil
}

// checkReadOnly takes the shared engine lock on f and validates its pages
// and layout.
func checkReadOnly(ctx context.Context, f *os.File) (*checkedPages, error) {
	if err := lockData(f, false); err != nil {
		return nil, err
	}
	if err := step(ctx, "data-file"); err != nil {
		return nil, err
	}
	pages, err := validate(f)
	if err != nil {
		return nil, err
	}
	return pages, step(ctx, "pages")
}
