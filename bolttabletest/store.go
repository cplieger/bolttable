package bolttabletest

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
)

const kitName = "bolttabletest"

// kitWait is how long each context the kit makes for its own opens and
// closes lasts.
const kitWait = 2 * time.Minute

// crashWait is how long Crash waits for the calls in flight.
var crashWait = kitWait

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

// NewStore creates a store under t.TempDir() with s and o, served by a
// Live: setup runs on that Live before its first open, so the first open
// already runs the app's hooks. The current handle closes in t.Cleanup. A
// failure, setup's included, fails the test. An empty o.Name is set to
// "bolttabletest", as NewDB does.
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
// t.Cleanup with a two-minute context, returning the DB and its path.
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
// ErrClosed), waits a bounded time for the calls, pins and transactions in
// flight to end, drops every OnCommit and AfterCommit delivery not yet
// started, then closes the engine, the descriptors and the lease, which
// releases the locks as a process exit does. Pending temporary files stay
// for the next writable open's clean-up. A Live is left with no open and
// no lease. A wait past two minutes fails the test naming each holder.
func Crash[H *bolttable.DB | *bolttable.Live](t testing.TB, h H) {
	t.Helper()
	if err := seam.Crash(h, crashWait); err != nil {
		t.Fatalf("bolttabletest: Crash: %v", err)
	}
}

func kitOptions(o bolttable.Options) bolttable.Options { //nolint:gocritic // hugeParam: Options by value, as the exported calls take it
	if o.Name == "" {
		o.Name = kitName
	}
	return o
}

// kitContext is a context of kitWait for the kit's own opens and closes;
// it outlives the test's context, which t.Cleanup already sees cancelled.
func kitContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), kitWait)
}
