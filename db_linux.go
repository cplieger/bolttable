package bolttable

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable/v2/internal/seam"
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
	ef      *os.File // the descriptor the engine took
	ws      *writeState
	plan    *plan          // the planning read's
	cleared []JournalEntry // the entries its commit point wrote, read back
	reach   []PathReach    // Report.Reach's entries
	live    *Live          // the Live the open serves, whose lease it runs under
	abs     string
	base    string
	copy    string // the path of the copy the open took, if any
	opts    Options
	last    lastStamp      // the stamp record the planning step read
	fp      fingerprintKey // the file's, which the planning step read
	pgSize  int            // the engine's page size
	owned   bool
	retired bool // retired/ holds something after the upgrade
	logTrim bool // the log holds an entry at or below head − retention after the commit point
}

// openStore runs the open's file steps, with the new store's steps for
// Create, then the planning read, for Open and Create alike. The open's
// epoch is drawn as it begins.
func openStore(ctx context.Context, path string, s *Schema, o *Options, b *birth, as openAs) (db *DB, err error) {
	var epoch [16]byte
	_, _ = rand.Read(epoch[:])
	abs, err := storePath(path, true)
	if err != nil {
		return nil, err
	}
	op := &opening{
		ctx: ctx, schema: s, opts: *o, abs: abs, base: filepath.Base(abs), logger: openLogger(o.Logger, o.Name),
		ws: newWriteState(o.faults, as.health()), live: as.live,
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
			db, err = nil, fileError(FilePrivateDir, op.priv.root.rel, cerr)
		}
	}()
	err = op.privateDir()
	if err != nil {
		return nil, err
	}
	if b != nil {
		err = op.create(b)
	} else {
		err = op.existing()
	}
	if err != nil {
		return nil, err
	}
	err = op.planningRead()
	if err != nil {
		return nil, err
	}
	opened = true
	return op.newDB(as, epoch), nil
}

// newDB is the DB of the open op completed, serving as. A plain open
// admits it here, so its retired deletion and log trim start; a Live's
// start at the Live's admission.
func (op *opening) newDB(as openAs, epoch [16]byte) *DB {
	o := &op.opts
	db := &DB{dbOpen: &dbOpen{
		handle: newHandle(op.engine, op.schema, op.abs, o.Name, o.retention()), lock: op.lock, ownLock: op.owned, writer: newWriter(op.logger),
		hooks: hooks{before: o.BeforeCommit, onCommit: o.OnCommit, onPanic: o.OnCallbackPanic},
		cause: OpenStart,
	}}
	db.epoch, db.fp, db.reach = epoch, op.fp, op.reach
	if as.live != nil {
		db.cause = as.cause
	}
	if op.plan != nil {
		db.upgrade.Damaged, db.sealed = op.plan.damaged, op.plan.sealed
		for i := range op.cleared {
			copy(op.cleared[i].Generation[:16], epoch[:])
		}
		db.upgrade.Attempt, db.upgrade.Cleared = op.plan.attempt, op.cleared
		db.upgrade.Copy = op.copy
	}
	db.writer.last = op.last
	db.ws, db.file, db.live = op.ws, op.ef, as.live
	db.damage = &logDamage{logger: op.logger}
	db.retired.left, db.logTrim.left = op.retired, op.logTrim
	db.resume = func() {
		db.resumeRetired()
		db.resumeLogTrim()
	}
	if as.live == nil {
		db.admitRetired()
		db.admitLogTrim()
	}
	db.data = &dataFile{f: op.ef, path: op.abs, pageSize: op.pgSize}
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
	if op.lock == nil || op.live != nil {
		return
	}
	op.lock.unadopt()
	if op.owned {
		_ = op.lock.Release()
	}
}

// lease runs the open under its Live's lease, or takes the lease through
// the anchor, or adopts Options.Lock.
func (op *opening) lease() error {
	if op.live != nil {
		op.lock = op.live.lock
		return step(op.ctx, "lease")
	}
	l, owned, err := takeLease(op.ctx, op.abs, &op.opts, op.logger)
	if err != nil {
		return err
	}
	op.lock, op.owned = l, owned
	return step(op.ctx, "lease")
}

func (op *opening) noteReach(kind string, reach *filesafe.Reach) {
	if reach != nil {
		op.reach = append(op.reach, PathReach{PathKind: kind, Grant: grantOf(reach)})
	}
}

// privateDir creates or proves the private directory, work/ and copies/,
// opens each as a root, and refuses the open while the install
// mark stands.
func (op *opening) privateDir() error {
	p, err := openPrivateDir(op.lock.anchor, op.base, op.logger)
	if err != nil {
		return err
	}
	op.priv = p
	op.noteReach("directory", p.reach)
	if err := p.markStands(); err != nil {
		return err
	}
	return step(op.ctx, "private-dir")
}

// existing opens and locks an existing data file, validates its pages
// and reads its layout, cleans the private directory, syncs the parent,
// makes the meta pages durable and opens the engine.
func (op *opening) existing() error {
	f, reach, err := openDataFile(op.lock.anchor, op.base, os.O_RDWR, op.logger)
	if err != nil {
		return err
	}
	op.file = f
	op.noteReach("data", reach)
	if err := lockData(f, "", true); err != nil {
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
	return op.startEngine(f, pages.pageSize())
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
			return metaNotDurable(err)
		}
	}
	if err := metaSync(int(f.Fd())); err != nil {
		return metaNotDurable(err)
	}
	return nil
}

// metaNotDurable is the durable-meta step's refusal of the open.
func metaNotDurable(err error) error {
	return &FileError{Check: FileData, step: "the meta pages are not durable", Err: fmt.Errorf("%w: make the meta pages durable: %w", ErrCommit, free(err))}
}

func (op *opening) startEngine(f *os.File, pageSize int) error {
	op.file = nil // startEngine owns f on every exit
	e, err := startEngine(f, false, op.logger)
	if err != nil {
		return err
	}
	op.engine, op.ef, op.pgSize = e, f, pageSize
	return step(op.ctx, "engine")
}

// create checks that no data file exists, cleans the private directory
// under the lease alone, and builds the store in work/ to link it whole.
func (op *opening) create(b *birth) error {
	if f, _, err := openDataFile(op.lock.anchor, op.base, os.O_RDONLY, op.logger); err == nil {
		closeDescriptor(f)
		return fileError(FileData, "", fs.ErrExist)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := step(op.ctx, "data-file"); err != nil {
		return err
	}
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
	linked, err = op.build(b, name)
	return err
}

// build creates, locks and initialises the work/ file name, runs the birth,
// links the file to the data path and unlinks the work/ name; linked
// reports whether the link was attempted, after which the work/ name is
// left for the next writable open's clean-up.
func (op *opening) build(b *birth, name string) (linked bool, err error) {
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
	if err := lockData(f, work, true); err != nil {
		return false, err
	}
	if err := step(op.ctx, "work-file"); err != nil {
		return false, err
	}
	if err := op.startEngine(f, newPageSize); err != nil {
		return false, err
	}
	b.data = &dataFile{f: f, path: joinRoot(op.priv.work.Root, name), pageSize: newPageSize}
	if err := op.birth(b); err != nil {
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
func (op *opening) birth(b *birth) (err error) {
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
	if werr := b.write(op.ctx, op.abs, tx); werr != nil {
		return werr
	}
	if _, cerr := commitEngine(tx); cerr != nil {
		return fmt.Errorf("%w: the birth commit: %w", ErrCommit, cerr)
	}
	committed = true
	return nil
}

// planningRead is the open's planning step: the library bucket, the stamp
// record, every manifest and the comparison in one read transaction, then
// the upgrade's steps.
func (op *opening) planningRead() error {
	var p *plan
	stampWell, earlier := true, false
	err := readLibrary(op.engine, func(tx *bbolt.Tx) error {
		manifests, err := checkLibrary(tx, op.schema)
		if err == nil {
			lib := tx.Bucket(libraryBucket)
			op.fp = fileKey(tx)
			op.last, stampWell = readStampRecord(lib)
			earlier = lib.Get(attemptKeyName) != nil
			p, err = compare(tx, op.schema, manifests)
		}
		return err
	})
	if err != nil {
		return err
	}
	if !stampWell {
		eventStampRecordReplaced.log(op.logger)
	}
	if err := step(op.ctx, "library"); err != nil {
		return err
	}
	op.plan = p
	h := newHandle(op.engine, op.schema, op.abs, op.opts.Name, op.opts.retention())
	h.ws, h.file = op.ws, op.ef
	if err := op.upgrade(&h, p, earlier); err != nil {
		if errors.Is(err, ErrCommitUnknown) && !op.ws.abandoned.Load() {
			// unwind would drop the close's error.
			if cerr := h.closeEngine(); cerr != nil {
				err = errors.Join(err, cerr)
			}
			op.engine = nil
		}
		return upgradeFailed(err)
	}
	return op.readBack(p)
}

// upgrade runs the upgrade's steps after the plan: an earlier attempt
// retired, staging, the copy and the commit point. A failure after
// staging wrote attempt retires this attempt at once, unless the failure
// is a crash's or a commit's whose outcome is unknown, which leave it for
// the next open.
func (op *opening) upgrade(h *handle, p *plan, earlier bool) error {
	if earlier {
		if err := retireAttempt(h); err != nil {
			return err
		}
	}
	err := op.apply(h, p)
	if _, stop := errors.AsType[halted](err); err != nil && !stop && len(p.staged) > 0 && p.attempt != 0 && !op.ws.abandoned.Load() {
		if rerr := retireAttempt(h); rerr != nil {
			err = errors.Join(err, rerr)
		}
	}
	return err
}

// apply stages p's structures, takes the copy a clear needs and runs the
// commit point, the open's context checked before each.
func (op *opening) apply(h *handle, p *plan) error {
	if err := p.stage(op.ctx, h); err != nil {
		return err
	}
	if err := op.ctx.Err(); err != nil {
		return err
	}
	if len(p.cleared) > 0 {
		if err := op.ws.upgradeFault(seam.StepCopy, 0); err != nil {
			return err
		}
		c, err := oldCopy(op.ctx, op.engine, op.priv, op.opts.Reset.keep(), op.logger)
		if err != nil {
			return err
		}
		op.copy = c
		if err := op.ctx.Err(); err != nil {
			return err
		}
	}
	return commitPoint(h, p)
}

func (op *opening) readBack(p *plan) error {
	var pending [][2]string
	err := readLibrary(op.engine, func(tx *bbolt.Tx) (derr error) {
		pending = pendingResets(tx, op.schema)
		if op.cleared, derr = p.clearedEntries(tx, op.schema); derr != nil {
			return derr
		}
		op.retired = tx.Bucket(libraryBucket).Bucket(retiredBucket) != nil
		op.logTrim, derr = logTrimDue(tx, op.opts.retention())
		return derr
	})
	if err != nil {
		return err
	}
	logPending(op.logger, pending)
	return nil
}

// upgradeFailed is err, a failure of the open's upgrade steps, joined
// under ErrUpgrade; a context error stays the caller's own, and a
// declaration's refusal, a *ContractError, stays as it is, unless a
// retirement after either halted the open.
func upgradeFailed(err error) error {
	_, refused := errors.AsType[*ContractError](err)
	if _, stop := errors.AsType[halted](err); !stop && (refused || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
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
		return nil, fileError(FileData, "", err)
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
		return nil, fileError(FileData, "", err)
	}
	logger := openLogger(o.Logger, "")
	f, _, err := openDataFile(anchor, filepath.Base(abs), os.O_RDONLY, logger)
	_ = anchor.Close()
	if err != nil {
		return nil, err
	}
	pages, cerr := checkReadOnly(ctx, f)
	if cerr != nil {
		closeDescriptor(f)
		return nil, cerr
	}
	e, err := startEngine(f, true, logger)
	if err != nil {
		return nil, err
	}
	return serveReadOnly(ctx, e, &dataFile{f: f, path: abs, pageSize: pages.pageSize()}, s, logger)
}

// serveReadOnly reads the library of e, the read-only engine on data's
// file, and answers the ReadDB it serves; on every other way out, a log
// handler's panic included, it closes e.
func serveReadOnly(ctx context.Context, e *bbolt.DB, data *dataFile, s *Schema, logger *slog.Logger) (db *ReadDB, err error) {
	defer func() {
		if db == nil {
			_ = engineClose(e.Close)
		}
	}()
	if serr := step(ctx, "engine"); serr != nil {
		return nil, serr
	}
	var gate *readGate
	var fp fingerprintKey
	var pending [][2]string
	err = readLibrary(e, func(tx *bbolt.Tx) error {
		manifests, cerr := checkLibrary(tx, s)
		if cerr == nil {
			fp = fileKey(tx)
			gate, cerr = readGateOf(tx, s, manifests)
		}
		if cerr == nil {
			pending = pendingResets(tx, s)
		}
		return cerr
	})
	if err != nil {
		return nil, err
	}
	logPending(logger, pending)
	if serr := step(ctx, "library"); serr != nil {
		return nil, serr
	}
	r := &ReadDB{handle: newHandle(e, s, data.path, "", 0)}
	r.gate, r.damage, r.fp = gate, &logDamage{logger: logger}, fp
	r.data = data
	_, _ = rand.Read(r.epoch[:])
	return r, nil
}

// checkReadOnly takes the shared engine lock on f and validates its pages
// and layout.
func checkReadOnly(ctx context.Context, f *os.File) (*checkedPages, error) {
	if err := lockData(f, "", false); err != nil {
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
