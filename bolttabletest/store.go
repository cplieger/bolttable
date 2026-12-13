package bolttabletest

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
)

// kitName is the Build and Name the kit sets where Options leaves them
// empty.
const kitName = "bolttabletest"

// crashWait is how long Crash waits for the calls in flight.
var crashWait = 10 * time.Second

// Store is a store the kit created under t.TempDir(), served by a Live.
type Store struct {
	Schema *bolttable.Schema
	Live   *bolttable.Live // the current handle; Restart and Crash replace it
	// Setup registers the app's OnOpen hooks on each Live the store
	// creates, before that Live's first open; nil registers none.
	Setup   func(l *bolttable.Live) error
	Path    string
	Options bolttable.Options // as given, with the kit's defaults set
}

// NewStore creates a store at a new path under t.TempDir() with s and o:
// Create, closing the *DB it returns (no open of a Live creates a file),
// then NewLive, then setup on that handle, then Live.Open, so the first
// open already runs the app's hooks. It closes the current handle in
// t.Cleanup. A failure, setup's included, fails the test. An empty o.Build
// or o.Name is set to "bolttabletest" (both are required); NewDB does the
// same.
func NewStore(t testing.TB, s *bolttable.Schema, o bolttable.Options, setup func(l *bolttable.Live) error) *Store { //nolint:gocritic // hugeParam: Options by value is the exported signature
	t.Helper()
	o = kitOptions(o)
	path := filepath.Join(t.TempDir(), "store.db")
	ctx, cancel := kitContext()
	defer cancel()
	db, err := bolttable.Create(ctx, path, s, o, nil)
	if err != nil {
		t.Fatalf("bolttabletest: Create: %v", err)
	}
	if err := db.Close(ctx); err != nil {
		t.Fatalf("bolttabletest: close the created store: %v", err)
	}
	st := &Store{Path: path, Schema: s, Options: o, Setup: setup}
	st.start(t)
	t.Cleanup(func() {
		ctx, cancel := kitContext()
		defer cancel()
		if err := st.Live.Close(ctx); err != nil {
			t.Errorf("bolttabletest: close the store: %v", err)
		}
	})
	return st
}

// Reopen reopens the same handle with Live.Reopen (cause OpenReopen), as
// an app's own maintenance reopen does; the hooks registered on it run.
func (st *Store) Reopen(t testing.TB) {
	t.Helper()
	ctx, cancel := kitContext()
	defer cancel()
	if err := st.Live.Reopen(ctx); err != nil {
		t.Fatalf("bolttabletest: Reopen: %v", err)
	}
}

// Restart is a clean process restart: Live.Close on the current handle,
// which releases its lease, then a fresh handle as NewStore builds one
// (NewLive, which takes the lease again, Setup, Live.Open with cause
// OpenStart). Live then holds the fresh handle; the closed one answers
// ErrClosed.
func (st *Store) Restart(t testing.TB) {
	t.Helper()
	ctx, cancel := kitContext()
	defer cancel()
	if err := st.Live.Close(ctx); err != nil {
		t.Fatalf("bolttabletest: Restart: close: %v", err)
	}
	st.start(t)
}

// Crash is a restart after a kill: Crash on the current handle, then a
// fresh handle as Restart builds one, whose open finds the file as the
// kill left it.
func (st *Store) Crash(t testing.TB) {
	t.Helper()
	Crash(t, st.Live)
	st.start(t)
}

// start sets Live to a fresh handle: NewLive, Setup, Live.Open.
func (st *Store) start(t testing.TB) {
	t.Helper()
	ctx, cancel := kitContext()
	defer cancel()
	l, err := bolttable.NewLive(ctx, st.Path, st.Schema, st.Options)
	if err != nil {
		t.Fatalf("bolttabletest: NewLive: %v", err)
	}
	if st.Setup != nil {
		if err := st.Setup(l); err != nil {
			_ = l.Close(ctx)
			t.Fatalf("bolttabletest: setup: %v", err)
		}
	}
	if err := l.Open(ctx); err != nil {
		_ = l.Close(ctx)
		t.Fatalf("bolttabletest: Live.Open: %v", err)
	}
	st.Live = l
}

// NewDB is NewStore for a plain DB: it creates a new store under
// t.TempDir() with Create (no open creates a file) and closes it in
// t.Cleanup with a 10 s context, returning the DB and its path.
func NewDB(t testing.TB, s *bolttable.Schema, o bolttable.Options) (*bolttable.DB, string) { //nolint:gocritic // hugeParam: Options by value is the exported signature
	t.Helper()
	path := filepath.Join(t.TempDir(), "store.db")
	ctx, cancel := kitContext()
	defer cancel()
	db, err := bolttable.Create(ctx, path, s, kitOptions(o), nil)
	if err != nil {
		t.Fatalf("bolttabletest: Create: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := kitContext()
		defer cancel()
		if err := db.Close(ctx); err != nil {
			t.Errorf("bolttabletest: close the store: %v", err)
		}
	})
	return db, path
}

// Crash stops h as a process killed after its last durable commit would
// stop, at a quiescent boundary: it admits no further call (each answers
// ErrClosed), waits up to 10 s for the calls, pins and transactions in
// flight to end, drops every OnCommit and AfterCommit delivery not yet
// started, then closes the engine, the descriptors and the lease, which
// releases the locks as a process exit does. Pending temporary files stay
// for the next writable open's clean-up. A Live is left with no open and
// no lease. A wait that passes 10 s fails the test naming each holder.
func Crash[H *bolttable.DB | *bolttable.Live](t testing.TB, h H) {
	t.Helper()
	if err := seam.Crash(h, crashWait); err != nil {
		t.Fatalf("bolttabletest: Crash: %v", err)
	}
}

// kitOptions is o with the kit's Build and Name where o leaves them empty.
func kitOptions(o bolttable.Options) bolttable.Options { //nolint:gocritic // hugeParam: Options by value, as the exported calls take it
	if o.Build == "" {
		o.Build = kitName
	}
	if o.Name == "" {
		o.Name = kitName
	}
	return o
}

// kitContext bounds each kit call by 10 s; it outlives the test's context,
// which t.Cleanup already sees cancelled.
func kitContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}
