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
	plan    *plan
	cleared []JournalEntry
	pending [][2]string // the pending resets it logs, by table and reason
	reach   []PathReach
	live    *Live // the Live the open serves, whose lease it runs under
	abs     string
	base    string
	copy    string
	opts    Options
	last    lastStamp
	fp      fingerprintKey
	pgSize  int
	owned   bool
	retired bool // a retired bucket remains for deferred deletion
	logTrim bool
}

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
		ch := op.plan.changes
		db.upgrade.Created, db.upgrade.Rebuilt, db.upgrade.Removed, db.upgrade.Recorded = ch.created, ch.rebuilt, ch.removed, ch.recorded
	}
	db.writer.last = op.last
	db.ws, db.file, db.live = op.ws, op.ef, as.live
	db.damage = &logDamage{logger: op.logger}
	db.retired = maintenance{work: &retiredWork, pending: op.retired}
	db.logTrim = maintenance{work: &logTrimWork, pending: op.logTrim}
	db.resume = db.resumeMaintenance
	db.data = &dataFile{f: op.ef, path: op.abs, pageSize: op.pgSize}
	return db
}

// Defer lease release until after engine or descriptor cleanup so it
// still runs if the engine close exits its goroutine.
func (op *opening) unwind() {
	defer op.releaseLease()
	switch {
	case op.engine != nil && op.ws.abandoned.Load():
		releaseEngineFile(op.ef)
	case op.engine != nil:
		_ = engineClose(op.engine)
	case op.file != nil:
		closeDescriptor(op.file)
	}
}

// releaseLease gives back the lease of a failed open: an adopted Lock is
// the caller's again, one the open took is released, and a Live keeps its
// own.
func (op *opening) releaseLease() {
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

// Check markStands before create or existing can clean the work directory.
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

// Validate the locked file before cleanup or rewriting. Make its meta
// pages durable before handing the descriptor to the engine.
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
	// Sync the parent after cleanup so a directory-sync failure stops the
	// open before either meta page is rewritten.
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

// Rewrite both meta pages before syncing, even if one failed validation.
// After failed writeback the cache can be newer than disk, and the engine
// may reuse pages still referenced by the older on-disk meta.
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

func metaNotDurable(err error) error {
	return &FileError{Check: FileData, step: "the meta pages are not durable", Err: fmt.Errorf("%w: make the meta pages durable: %w", ErrCommit, free(err))}
}

func (op *opening) startEngine(f *os.File, pageSize int) error {
	op.file = nil // transfer descriptor cleanup out of unwind
	e, err := startEngine(f, false, op.logger)
	if err != nil {
		return err
	}
	op.engine, op.ef, op.pgSize = e, f, pageSize
	return step(op.ctx, "engine")
}

// Clean the private directory under the lease before building the
// unpublished file, while there is no data-file lock to hold.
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

// Report any link attempt so the caller leaves any remaining work name
// for the next writable open if publication may have occurred.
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

// If rollback panics or exits its goroutine, mark the engine abandoned
// so unwind releases its descriptor directly.
func (op *opening) birth(b *birth) (err error) {
	tx, err := beginEngine(op.engine, true)
	if err != nil {
		return engineFault("begin the birth transaction", err)
	}
	var st commitState
	committed := false
	defer func() {
		if committed {
			return
		}
		if pe := rollbackEngine(tx, op.ws.abandonOnRollback); pe != nil {
			err = errors.Join(err, pe)
		}
	}()
	if werr := b.write(op.ctx, op.abs, tx); werr != nil {
		return werr
	}
	if _, cerr := commitEngine(tx, commitHook, &st, &committed); cerr != nil {
		return fmt.Errorf("%w: the birth commit: %w", ErrCommit, cerr)
	}
	return nil
}

// Read the manifests and comparison inputs in one snapshot. Release
// the read transaction before starting upgrade writes.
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
		if err == nil && p.empty() {
			err = op.readState(tx, nil)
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
	u := &upgrading{h: &h}
	if err := op.upgrade(u, p, earlier); err != nil {
		if u.unknown && !op.ws.abandoned.Load() {
			// unwind would drop the close's error.
			if cerr := h.closeEngine(); cerr != nil {
				err = errors.Join(err, cerr)
			}
			op.engine = nil
		}
		return err
	}
	logPending(op.logger, op.pending)
	return nil
}

// Retire the earlier attempt before reusing staging buckets.
func (op *opening) upgrade(u *upgrading, p *plan, earlier bool) error {
	if earlier {
		moved, err := u.retire()
		if err != nil {
			return err
		}
		op.retired = op.retired || moved
	}
	err := op.apply(u, p)
	// Stop upgrade writes after a halt or engine abandonment. Leave any
	// surviving attempt for the next open. See durableMeta for the risk
	// of reusing pages after an unknown commit.
	if err != nil && !u.halt && len(p.staged) > 0 && p.attempt != 0 && !op.ws.abandoned.Load() {
		if _, rerr := u.retire(); rerr != nil {
			err = errors.Join(err, rerr)
		}
	}
	return err
}

// Take the clear's copy before the commit point so it captures the old
// store.
func (op *opening) apply(u *upgrading, p *plan) error {
	if err := p.stage(op.ctx, u); err != nil {
		return err
	}
	if len(p.cleared) > 0 {
		if err := u.fault(seam.StepCopy, 0); err != nil {
			return opFailed.answer(err, nil)
		}
		c, ended, err := oldCopy(op.ctx, op.engine, op.priv, op.opts.Reset.keep(), op.ws.diskFree, op.logger)
		switch {
		case ended:
			return opCancelled.answer(err, nil)
		case err != nil:
			return opFailed.answer(err, nil)
		}
		op.copy = c
	}
	flagged, err := commitPoint(op.ctx, u, p, func(tx *bbolt.Tx) error { return op.readState(tx, p) })
	for _, f := range flagged {
		eventDriftFlagged.log(op.logger, f.table, f.code)
	}
	return err
}

// Read report and maintenance state in the planning snapshot or, for
// an upgrade, inside the transaction that changes that state.
func (op *opening) readState(tx *bbolt.Tx, p *plan) (err error) {
	op.pending = pendingResets(tx, op.schema)
	if p != nil {
		if op.cleared, err = p.clearedEntries(tx, op.schema); err != nil {
			return err
		}
	}
	op.retired = tx.Bucket(libraryBucket).Bucket(retiredBucket) != nil
	op.logTrim, err = logTrimDue(tx, op.opts.retention())
	return err
}

// Keep application calls, including logging, outside read. A panic
// inside the guarded callback is classified as a file error.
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

// Check pages and layout through the locked descriptor so validation
// applies to the file already opened by the caller.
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
	// Pass the lookup's presence bit through so an empty value is checked.
	return c, checkLayout(layout, ok)
}

func checkFile(f *os.File) (*checkedPages, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, fileError(FileData, "", err)
	}
	return checkPages(f, fi.Size())
}

// Pass the descriptor locked by checkReadOnly straight to startEngine.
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

// Defer engine close until a ReadDB owns it so a failing check or a
// panic in the log handler still releases the engine.
func serveReadOnly(ctx context.Context, e *bbolt.DB, data *dataFile, s *Schema, logger *slog.Logger) (db *ReadDB, err error) {
	defer func() {
		if db == nil {
			_ = engineClose(e)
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

// Hold the shared lock during validation to exclude engine writers
// while checking pages and layout.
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
