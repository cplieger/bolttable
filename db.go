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

	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

// Open opens the store at path under s, makes it when there is none
// (Report.New) and brings an older one to s's form (Report.Copy). A store
// whose file is gone while copies of it are there is not made anew: that
// answers a *FileError wrapping fs.ErrNotExist. A zero-length or
// uninitialized file answers ErrInvalidFile. Open ends the declarations of s, holds the
// exclusive lease on path and checks the file's pages before it answers.
// ctx bounds the whole open; a failed open closes what it opened, in
// reverse order, and releases a lease it took.
func Open(ctx context.Context, path string, s *Schema, o Options) (*DB, error) { //nolint:gocritic // hugeParam: Options by value is the exported signature
	o, err := admitOpen(s, &o)
	if err != nil {
		return nil, err
	}
	db, err := openStore(ctx, path, s, &o)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	db.endAtOpen(ctx)
	db.startCleaner()
	return db, nil
}

// admitOpen checks the options before it seals a clean schema, so a refused
// option leaves a clean schema unsealed for the caller to correct and open
// again.
func admitOpen(s *Schema, o *Options) (Options, error) {
	if !hostLittleEndian() {
		return Options{}, errBigEndian
	}
	if s != nil && s.refuse(nil) != nil {
		return Options{}, s.seal()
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
	return s.seal()
}

// DB is one open of a bolttable file. Its methods are safe for concurrent
// use.
type DB struct {
	onCommit    func(ctx context.Context, changes []Change)
	lock        *Lock
	isNew       bool                                    // this open made the store
	copy        string                                  // the file from before this open's update, or ""
	emptied     []string                                // the namespaces the update emptied
	damagedFile string                                  // where the damaged records the update left out are
	app         string                                  // Options.App
	copied      func(ctx context.Context, tx *Tx) error // Options.Copied
	done        chan struct{}                           // closed once the DB is
	restore     *RestoreInfo
	restoring   sync.Mutex // one PlaceRestore or CancelRestore at a time
	damaged     int        // how many
	writer      writer
	handle
	crashed atomic.Bool // a crash runs: deliveries not yet started run nothing
	ownLock bool        // the open took the lease, so its close releases it
}

// View runs fn in one read transaction over a consistent snapshot and
// returns fn's error as is. Every read in fn sees the same moment. A ctx that
// has ended answers its error; a View inside a transaction of the same store,
// or of a second store inside a read of this one, answers ErrMisuse.
func (db *DB) View(ctx context.Context, fn func(*ReadTx) error) error {
	return db.view(ctx, fn)
}

// Close ends the store: no call begins any more, and once the calls and
// callbacks in flight have ended it closes the file and releases the lease
// Open took. When ctx ends first it answers an error that names what still
// runs, and the store stays open. A second Close returns nil. After a save
// whose outcome is unknown it closes all the same and answers ErrWriteFenced.
// Close from inside a transaction or a callback of this store answers
// ErrMisuse.
func (db *DB) Close(ctx context.Context) error {
	return db.close(ctx, func() {
		close(db.done)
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

// handle is a DB's engine and the admission of its calls.
type handle struct {
	engine *bbolt.DB
	schema *Schema
	idle   chan struct{} // closed when the last call in flight leaves a closing handle
	// closing holds one Close at a time, a channel so a waiting Close
	// keeps its deadline; closer is the Close holding it while that Close
	// closes the handle, nil once it returns.
	closing  chan struct{}
	closer   *holder
	closeErr error
	holders  map[*holder]struct{} // what is in flight
	ws       *writeState
	file     *os.File // the data-file descriptor the engine took
	path     string   // the data file's absolute path, which orders writes on two files
	name     string
	clock    func() time.Time // Options.Now
	fp       fingerprintKey   // the file's, read by the open's library read
	mu       sync.Mutex
	draining bool
	closed   bool
}

func newHandle(engine *bbolt.DB, s *Schema, path, name string) handle {
	return handle{engine: engine, schema: s, path: path, name: name, clock: time.Now, closing: make(chan struct{}, 1), holders: map[*holder]struct{}{}}
}

func closedError(store string) error { return fmt.Errorf("%w (store %s)", ErrClosed, store) }

// admit registers a call of kind in flight ; false once the handle is closing or closed.
func (h *handle) admit(kind string) (*holder, bool) {
	c := newHolder(kind)
	h.mu.Lock()
	refused := h.draining || h.closed
	if !refused {
		h.holders[c] = struct{}{}
	}
	h.mu.Unlock()
	if refused {
		return nil, false
	}
	return c, true
}

// hold registers library work in flight that admission never refuses: a
// group's runner, or a delivery.
func (h *handle) hold(kind string) *holder {
	h.mu.Lock()
	defer h.mu.Unlock()
	c := &holder{kind: kind, started: time.Now()}
	h.holders[c] = struct{}{}
	return c
}

func (h *handle) leave(c *holder) {
	h.mu.Lock()
	delete(h.holders, c)
	if len(h.holders) == 0 && h.idle != nil {
		close(h.idle)
		h.idle = nil
	}
	h.mu.Unlock()
}

func (h *handle) view(ctx context.Context, fn func(*ReadTx) error) error {
	if fn == nil {
		return fmt.Errorf("%w: View of a nil function", ErrMisuse)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.refuseNested(ctx, "View", false); err != nil {
		return err
	}
	c, ok := h.admit(holdView)
	if !ok {
		return closedError(h.name)
	}
	defer h.leave(c)
	tx, err := h.begin(false)
	if err != nil {
		return h.beginFailure("begin a read transaction", err)
	}
	r := newReadTx(mark(ctx, marker{open: h, path: h.path, kind: markRead}), tx, h.schema)
	r.fp, r.now = h.fp, h.clock()
	defer func() {
		r.end()
		_ = tx.Rollback()
	}()
	return fn(r)
}

// close drains the calls in flight within ctx, then closes the engine and
// runs release.
func (h *handle) close(ctx context.Context, release func()) error {
	if err := h.refuseWait(ctx, "Close"); err != nil {
		return err
	}
	closer := newHolder("Close")
	select {
	case h.closing <- struct{}{}:
	case <-ctx.Done():
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.closed && h.closer == nil {
			return nil
		}
		var held []*holder
		if h.closer != nil {
			held = append(held, h.closer)
		}
		return stillRunning("Close", held, ctx.Err())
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
	if err := h.drain(ctx, "Close"); err != nil {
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
// answers an error wrapping errCloseFailed. After an engine rollback
// panicked the engine's close is never called: the descriptor is unlocked
// and closed instead, and the close is reported incomplete.
func (h *handle) closeEngine() error {
	if h.ws != nil && h.ws.abandoned.Load() {
		releaseEngineFile(h.file)
		return fmt.Errorf("%w: the engine's rollback panicked, so its close was skipped", errCloseFailed)
	}
	err := engineClose(h.engine.Close)
	if err == nil && h.ws != nil && h.ws.faults.Close != nil {
		err = h.ws.faults.Close()
	}
	if err != nil {
		return fmt.Errorf("%w: %w", errCloseFailed, err)
	}
	return nil
}

// beginFailure is the answer to an engine begin that failed: the open's
// ErrWriteFenced when it is fenced, since a fenced open whose engine
// cannot begin lost its mapping and needs only a reopen, else an engine
// fault.
func (h *handle) beginFailure(what string, err error) error {
	if f := h.fenced(); f != nil {
		return f.err
	}
	return engineFault(what, err)
}

// beginHook, nil outside tests, answers an error in place of every engine
// transaction begin while it returns one.
var beginHook func() error

// begin begins an engine transaction.
func (h *handle) begin(writable bool) (*bbolt.Tx, error) {
	if beginHook != nil {
		if err := beginHook(); err != nil {
			return nil, err
		}
	}
	return beginEngine(h.engine, writable)
}

// beginEngine begins a transaction of e with a memory fault left to end
// the process, even under a guard: bbolt v1.5.1 reads the meta pages
// inside Begin under locks a recovered panic leaves held, so later calls
// and the close would wait forever. The next open's checks answer
// errReadFault.
func beginEngine(e *bbolt.DB, writable bool) (*bbolt.Tx, error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(false))
	if faultHook != nil && writable {
		faultHook("write begin")
	}
	return e.Begin(writable)
}

// engineClose closes an engine; tests replace it.
var engineClose = func(closeEngine func() error) error { return closeEngine() }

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
// memory fault while the engine reads the file is errReadFault and any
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
// the chain.
func engineOpenError(err error) error {
	switch {
	case errors.Is(err, bolterrors.ErrInvalid):
		return fmt.Errorf("%w: %w", errReadFault, err)
	case errors.Is(err, bolterrors.ErrVersionMismatch), errors.Is(err, bolterrors.ErrChecksum),
		errors.Is(err, bolterrors.ErrFreePagesNotLoaded):
		return fmt.Errorf("%w: %w", ErrInvalidFile, err)
	case isEngineError(err):
		return engineFault("open the engine", err)
	}
	return fmt.Errorf("bolttable: open the engine: %w", err)
}

// errFileAskedAgain refuses the engine's second OpenFile call.
var errFileAskedAgain = fmt.Errorf("%w: the engine asked for its file a second time", errInternal)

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
