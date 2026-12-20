package bolttable

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cplieger/bolttable/v2/internal/nosync"
	"github.com/cplieger/bolttable/v2/internal/pathfree"
	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

// Open opens the existing store at path under s and seals s. It never
// creates a file: no data file answers a *FileError (FileData) wrapping
// fs.ErrNotExist, and a zero-length or uninitialized one ErrInvalidFile.
// It holds the exclusive lease on path, validates the pages through the
// locked descriptor and reads every manifest before it answers. ctx
// bounds the whole open; a failed open closes what it opened, in reverse
// order, and releases a lease it took.
func Open(ctx context.Context, path string, s *Schema, o Options) (*DB, error) { //nolint:gocritic // hugeParam: Options by value is the exported signature
	o, err := admitOpen(s, &o)
	if err != nil {
		return nil, err
	}
	return admitted(openStore(ctx, path, s, &o, nil, openAs{}))
}

// admitted is a plain open's answer: its maintenance admitted once the
// open succeeded, every fallible step behind it.
func admitted(db *DB, err error) (*DB, error) {
	if err != nil {
		return nil, err
	}
	db.admitMaintenance()
	return db, nil
}

// OpenReadOnly opens path for reading without a lease, under the data
// file's shared engine lock, tried once: a writer holding the file answers
// ErrLocked. Like Open it never creates a file; it creates no lock file or
// private directory and never writes.
func OpenReadOnly(ctx context.Context, path string, s *Schema, o ReadOptions) (*ReadDB, error) {
	if !hostLittleEndian() {
		return nil, errBigEndian
	}
	if err := sealForOpen(s); err != nil {
		return nil, err
	}
	return openReadOnly(ctx, path, s, o)
}

// admitOpen checks the options before it seals a clean schema, so a refused
// option leaves a clean schema unsealed for the caller to correct and open
// again.
func admitOpen(s *Schema, o *Options) (Options, error) {
	if !hostLittleEndian() {
		return Options{}, errBigEndian
	}
	if s != nil && s.refuse(nil) != nil {
		return Options{}, s.Seal()
	}
	accepted, err := o.accepted()
	if err != nil {
		return Options{}, err
	}
	return accepted, sealForOpen(s)
}

func sealForOpen(s *Schema) error {
	if s == nil {
		return fmt.Errorf("%w: a nil Schema", ErrMisuse)
	}
	return s.Seal()
}

// DB is one open of a bolttable file. Its methods are safe for concurrent
// use.
type DB struct {
	*dbOpen
	pin *pinState // a pinned DB's pin; nil otherwise
}

// dbOpen is one writable open, which a Live's pinned DBs share.
type dbOpen struct {
	hooks   hooks
	lock    *Lock
	retired maintenance
	logTrim maintenance
	upgrade UpgradeReport
	reach   []PathReach // what the open's reach checks answered
	writer  writer
	handle
	sealed  int // how many stored Sealed tables the build does not declare
	cause   OpenCause
	crashed atomic.Bool // a crash runs: deliveries not yet started run nothing
	ownLock bool        // the open took the lease, so its close releases it
}

// ReadDB is one read-only open of a bolttable file. Its methods are safe
// for concurrent use.
type ReadDB struct {
	handle
}

// View runs fn in one read transaction over a consistent snapshot and
// returns fn's error as is. It runs nothing and answers ctx.Err() when ctx
// is already done, ErrMisuse for a nil fn, ErrReentrant for a ctx carrying
// a transaction of the same handle or a read of another writable handle
// (ErrReentrant lists the cases), and ErrClosed after Close; a fenced open
// whose engine can begin no transaction answers its *WriteFenceError.
func (db *DB) View(ctx context.Context, fn func(*ReadTx) error) error {
	return db.view(ctx, fn, db.pin)
}

// View is DB.View on a read-only open.
func (db *ReadDB) View(ctx context.Context, fn func(*ReadTx) error) error {
	return db.view(ctx, fn, nil)
}

// Close stops admission, waits within ctx, which must carry a deadline
// (else ErrMisuse), for the calls, pins, callbacks and library
// transactions in flight, closes the file and releases the lease Open
// took; ctx ending first answers a *DrainError and the handle keeps
// serving. A second Close returns nil. A failed engine close wraps
// ErrCloseFailed; a fenced open answers its *WriteFenceError, joined with
// that error. A ctx of this open's transaction or callback answers
// ErrReentrant; a Live's open, pinned or a hook's, ErrMisuse.
func (db *DB) Close(ctx context.Context) error {
	if db.live != nil {
		return fmt.Errorf("%w: Close of a DB a Live owns", ErrMisuse)
	}
	return db.close(ctx, func() {
		if db.ownLock {
			db.lock.unadopt()
			if err := db.lock.Release(); err != nil {
				db.closeErr = errors.Join(db.closeErr, err)
			}
			return
		}
		db.lock.unadopt()
	})
}

// Close is DB.Close on a read-only open, which holds no lease.
func (db *ReadDB) Close(ctx context.Context) error { return db.close(ctx, func() {}) }

// handle is what a DB and a ReadDB share: the engine and the admission of
// calls.
type handle struct {
	engine *bbolt.DB
	schema *Schema
	live   *Live         // the Live the open serves; nil otherwise
	idle   chan struct{} // closed when the last call in flight leaves a closing handle
	// closing holds one Close at a time, a channel so a waiting Close
	// keeps its deadline; closer is the Close holding it while that Close
	// closes the handle, nil once it returns.
	closing  chan struct{}
	closer   *holder
	closeErr error
	gate     *readGate            // a read-only open's, set on each ReadTx
	resume   func()               // restarts library work a failed drain stopped; nil on a read-only open
	holders  map[*holder]struct{} // what is in flight
	ws       *writeState          // a writable open's; nil on a read-only open
	file     *os.File             // the data-file descriptor the engine took
	damage   *logDamage           // the change-log damage this open's reads met
	path     string               // the data file's absolute path, which orders writes on two files
	stop     chan struct{}        // closed when a drain begins; a fresh one once a failed drain reopens admission
	data     *dataFile
	name     string
	epoch    [16]byte       // the open's, drawn as it begins
	fp       fingerprintKey // the file's, read by the open's library read
	keep     uint64         // Options.retention, which each logged revision trims by; 0 on a read-only open, which logs none
	mu       sync.Mutex
	draining bool
	closed   bool
}

func newHandle(engine *bbolt.DB, s *Schema, path, name string, keep uint64) handle {
	return handle{engine: engine, schema: s, path: path, name: name, keep: keep, closing: make(chan struct{}, 1), stop: make(chan struct{}), holders: map[*holder]struct{}{}}
}

// closedError is the package's one closed-handle constructor.
func closedError(store string) *ClosedError {
	return &ClosedError{Store: store, Class: ClassUnreadable}
}

// admit registers a call of kind in flight under ctx's label, under pin
// when it is a pinned DB's; false once the handle is closing or closed or
// the pin is released.
func (h *handle) admit(ctx context.Context, kind HolderKind, pin *pinState) (*holder, bool) {
	c := newHolder(ctx, kind)
	if pin != nil && !pin.enter() {
		return nil, false
	}
	h.mu.Lock()
	refused := h.draining || h.closed
	if !refused {
		c.pin = pin
		h.holders[c] = struct{}{}
	}
	h.mu.Unlock()
	if refused {
		if pin != nil {
			pin.exit()
		}
		return nil, false
	}
	return c, true
}

// hold registers library work in flight that admission never refuses: a
// group's runner, or a delivery.
func (h *handle) hold(kind HolderKind, label string) *holder {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.holdLocked(kind, label)
}

// holdLocked is hold with h.mu held.
func (h *handle) holdLocked(kind HolderKind, label string) *holder {
	c := &holder{kind: kind, label: label, started: time.Now()}
	h.holders[c] = struct{}{}
	return c
}

func (h *handle) leave(c *holder) {
	h.mu.Lock()
	h.leaveLocked(c)
	h.mu.Unlock()
	if c.pin != nil {
		c.pin.exit()
	}
}

// leaveLocked removes c from h's holders with h.mu held, leaving its pin
// to the caller.
func (h *handle) leaveLocked(c *holder) {
	delete(h.holders, c)
	if len(h.holders) == 0 && h.idle != nil {
		close(h.idle)
		h.idle = nil
	}
}

func (h *handle) view(ctx context.Context, fn func(*ReadTx) error, pin *pinState) error {
	if fn == nil {
		return fmt.Errorf("%w: View of a nil function", ErrMisuse)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.refuseNested(ctx, "View", false); err != nil {
		return err
	}
	c, ok := h.admit(ctx, HolderView, pin)
	if !ok {
		return closedError(h.name)
	}
	defer h.leave(c)
	tx, err := h.begin(false)
	if err != nil {
		return h.beginFailure("begin a read transaction", err)
	}
	r := newReadTx(mark(ctx, marker{open: h, path: h.path, kind: markRead}), tx, h.schema)
	r.epoch, r.fp = h.epoch, h.fp
	r.gate, r.damage, r.data = h.gate, h.damage, h.data
	defer func() {
		r.end()
		_ = tx.Rollback()
	}()
	return fn(r)
}

// close drains the calls in flight within ctx, then closes the engine and
// runs release.
func (h *handle) close(ctx context.Context, release func()) error {
	if _, ok := ctx.Deadline(); !ok {
		return fmt.Errorf("%w: Close needs a context with a deadline", ErrMisuse)
	}
	if err := h.refuseWait(ctx, "Close"); err != nil {
		return err
	}
	closer := newHolder(ctx, HolderMaintenance)
	select {
	case h.closing <- struct{}{}:
	case <-ctx.Done():
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.closed && h.closer == nil {
			return nil
		}
		var held []Holder
		if h.closer != nil {
			held = append(held, h.closer.report())
		}
		return &DrainError{Op: "close", Holders: held, Err: ctx.Err()}
	}
	defer func() {
		h.mu.Lock()
		h.closer = nil
		h.mu.Unlock()
		<-h.closing
	}()
	h.mu.Lock()
	closed := h.closed
	if !closed {
		h.closer = closer
	}
	h.mu.Unlock()
	if closed {
		return nil
	}
	if err := h.drain(ctx, "close"); err != nil {
		return err
	}
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.closeErr = h.closeEngine()
	release()
	h.closeErr = h.closeAnswer(h.closeErr)
	return h.closeErr
}

// closeEngine closes the engine, then asks Faults.Close; either failure
// answers an error wrapping ErrCloseFailed. After an engine rollback that
// panicked or ended its goroutine the engine's close is never called: the
// descriptor is unlocked and closed instead, and the close is reported
// incomplete.
func (h *handle) closeEngine() error {
	if h.ws != nil && h.ws.abandoned.Load() {
		releaseEngineFile(h.file)
		return fmt.Errorf("%w: the engine's rollback panicked or ended its goroutine, so its close was skipped", ErrCloseFailed)
	}
	err := engineCause(engineClose(h.engine))
	if err == nil && h.ws != nil && h.ws.faults.Close != nil {
		err = h.ws.faults.Close()
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCloseFailed, err)
	}
	return nil
}

// beginFailure is the answer to an engine begin that failed: the open's
// *WriteFenceError when it is fenced, since a fenced open whose engine
// cannot begin lost its mapping and needs only a reopen, else an engine
// fault.
func (h *handle) beginFailure(what string, err error) error {
	if f := h.fenced(); f != nil {
		return f.err
	}
	return engineFault(what, err)
}

// beginHook, nil outside tests, answers an error in place of every begin
// of a handle's engine transactions and of every meta check while it
// returns one.
var beginHook func() error

// begin begins an engine transaction.
func (h *handle) begin(writable bool) (*bbolt.Tx, error) { return beginTx(h.engine, writable) }

// beginTx begins a transaction of e, or answers beginHook's error.
func beginTx(e *bbolt.DB, writable bool) (*bbolt.Tx, error) {
	if beginHook != nil {
		if err := beginHook(); err != nil {
			return nil, err
		}
	}
	return beginEngine(e, writable)
}

// beginEngine begins a transaction of e with a memory fault left to end
// the process, even under a guard: bbolt v1.5.1 reads the meta pages
// inside Begin under locks a recovered panic leaves held, so later calls
// and the close would wait forever. The next open's checks answer
// ErrReadFault.
func beginEngine(e *bbolt.DB, writable bool) (*bbolt.Tx, error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(false))
	if faultHook != nil && writable {
		faultHook("write begin")
	}
	return e.Begin(writable)
}

// engineClose closes e. A test's engineCloseHook then answers in place of
// the close, so a fault or an exit it makes follows the real close.
func engineClose(e *bbolt.DB) error {
	err := e.Close()
	if engineCloseHook != nil {
		return engineCloseHook(err)
	}
	return err
}

// engineCloseHook, nil outside tests, gets the answer of each close made
// through engineClose. A hook that ends its goroutine leaves only the
// clean-up its caller defers: a failed open's unwind, the rewrite's and a
// copy's.
var engineCloseHook func(err error) error

// engineOpen is every engine open the package makes; tests replace it.
var engineOpen = bbolt.Open

// Test seams, nil outside tests: engineOptionsHook sees the options of
// every engine open, descriptorHook each data-file descriptor the open
// validates and hands to the engine, and openStepHook answers an error at
// a named step of an open.
var (
	engineOptionsHook func(bbolt.Options)
	descriptorHook    func(event string, f *os.File)
	openStepHook      func(step string) error
)

// closeDescriptor closes a data-file descriptor the engine never took;
// tests count it.
var closeDescriptor = func(f *os.File) { _ = f.Close() }

// engineNoSync is the crash suite's no-sync red control, set only through
// internal/nosync.
var engineNoSync atomic.Bool

func init() { nosync.Set = engineNoSync.Store }

// newPageSize is the page size of a file the engine creates, given to it
// explicitly: bbolt v1.5.1's default is the same (internal/common/types.go,
// DefaultPageSize).
var newPageSize = os.Getpagesize()

// engineOptions are the fixed options of every engine open. OpenFile
// hands back f, the descriptor the open validated and locked, once:
// bbolt v1.5.1 asks again only from Tx.WriteTo with
// WriteFlag and from Tx.CopyFile, which the library never calls, so a
// second call is a library defect and never reopens the live file.
func engineOptions(f *os.File, readOnly bool, l *slog.Logger) *bbolt.Options {
	var handed atomic.Bool
	return &bbolt.Options{
		Timeout:         time.Nanosecond,
		NoSync:          engineNoSync.Load(),
		PreLoadFreelist: true,
		FreelistType:    bbolt.FreelistMapType,
		ReadOnly:        readOnly,
		InitialMmapSize: 1 << 30,
		PageSize:        newPageSize,
		OpenFile: func(string, int, os.FileMode) (*os.File, error) {
			if handed.Swap(true) {
				eventEngineFileReopened.log(l)
				return nil, errFileAskedAgain
			}
			if descriptorHook != nil {
				descriptorHook("handed", f)
			}
			return f, nil
		},
	}
}

// startEngine opens the engine on f with the fixed options, and owns f
// from the call on. A failed open has closed f when the engine took it; a
// memory fault while the engine reads the file is ErrReadFault and any
// other panic ErrInvalidFile, f then closed here, since the engine
// answered no handle, and so is f when the engine's open ends the
// goroutine.
func startEngine(f *os.File, readOnly bool, l *slog.Logger) (*bbolt.DB, error) {
	o := engineOptions(f, readOnly, l)
	if engineOptionsHook != nil {
		engineOptionsHook(*o)
	}
	var e *bbolt.DB
	var err error
	ended := false
	defer func() {
		if !ended {
			closeDescriptor(f)
		}
	}()
	faulted, pe := faultCatch(func() { e, err = engineOpen(f.Name(), 0o600, o) })
	ended = true
	switch {
	case faulted:
		closeDescriptor(f)
		return nil, pageFault()
	case pe != nil:
		closeDescriptor(f)
		return nil, fmt.Errorf("%w: the engine panicked reading the file", ErrInvalidFile)
	}
	if err != nil {
		return nil, engineOpenError(err)
	}
	return e, nil
}

// engineOpenError translates the engine's open error at the boundary. The
// engine opens only a file that passed the page check just before, or one
// whose meta pages it wrote itself, so ErrInvalid, no meta page it could
// read and accept, is a read it failed; a meta it rejects otherwise is an
// invalid file, any other engine error a defect, and an OS error stays in
// the chain as engineCause projects it.
func engineOpenError(err error) error {
	switch {
	case errors.Is(err, bolterrors.ErrInvalid):
		return fmt.Errorf("%w: %w", ErrReadFault, engineCause(err))
	case errors.Is(err, bolterrors.ErrVersionMismatch), errors.Is(err, bolterrors.ErrChecksum),
		errors.Is(err, bolterrors.ErrFreePagesNotLoaded):
		return fmt.Errorf("%w: %w", ErrInvalidFile, engineCause(err))
	case isEngineError(err):
		return engineFault("open the engine", err)
	}
	return fmt.Errorf("bolttable: open the engine: %w", engineCause(err))
}

// errFileAskedAgain refuses the engine's second OpenFile call; the
// projection keeps it by identity, so its words come back whole.
var errFileAskedAgain = fmt.Errorf("%w: the engine asked for its file a second time", ErrInternal)

// engineSentinels are the engine's sentinels.
var engineSentinels = []error{
	bolterrors.ErrDatabaseNotOpen, bolterrors.ErrInvalid, bolterrors.ErrInvalidMapping,
	bolterrors.ErrVersionMismatch, bolterrors.ErrChecksum, bolterrors.ErrTimeout,
	bolterrors.ErrTxNotWritable, bolterrors.ErrTxClosed, bolterrors.ErrDatabaseReadOnly,
	bolterrors.ErrFreePagesNotLoaded, bolterrors.ErrBucketNotFound, bolterrors.ErrBucketExists,
	bolterrors.ErrBucketNameRequired, bolterrors.ErrKeyRequired, bolterrors.ErrKeyTooLarge,
	bolterrors.ErrValueTooLarge, bolterrors.ErrMaxSizeReached, bolterrors.ErrIncompatibleValue,
	bolterrors.ErrSameBuckets, bolterrors.ErrDifferentDB,
}

// isEngineError reports whether err matches a sentinel of the engine.
func isEngineError(err error) bool {
	for _, s := range engineSentinels {
		if errors.Is(err, s) {
			return true
		}
	}
	return false
}

// engineCause is err, an error of the engine, projected as free projects
// it, with each of the engine's sentinels kept as its text alone, so no
// error of the engine joins a chain.
func engineCause(err error) error { return pathfree.Free(err, freeSentinels, engineSentinels) }

// step runs the open-step hook at the named step after checking ctx, so
// a cancelled open changes nothing more.
func step(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if openStepHook != nil {
		return openStepHook(name)
	}
	return nil
}
