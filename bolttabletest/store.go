package bolttabletest

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
)

// kitWait is how long each context the kit makes for its own opens and
// closes lasts.
const kitWait = 2 * time.Minute

// crashWait is how long Crash waits for the calls in flight.
var crashWait = kitWait

// Store is a store the kit created under t.TempDir().
type Store struct {
	Schema  *bolttable.Schema
	DB      *bolttable.DB // the current handle; Restart and Crash replace it
	Path    string
	Options bolttable.Options // as given, with a Name
}

// NewStore creates a store under t.TempDir() with s and o and closes its
// current handle in t.Cleanup. A failure fails the test. An empty o.Name is
// set to "bolttabletest".
func NewStore(t testing.TB, s *bolttable.Schema, o bolttable.Options) *Store { //nolint:gocritic // hugeParam: Options by value is the exported signature
	t.Helper()
	if o.Name == "" {
		o.Name = "bolttabletest"
	}
	st := &Store{Path: filepath.Join(t.TempDir(), "store.db"), Schema: s, Options: o}
	st.open(t)
	t.Cleanup(func() {
		ctx, cancel := kitContext()
		defer cancel()
		if err := st.DB.Close(ctx); err != nil {
			t.Errorf("bolttabletest: close the store: %v", err)
		}
	})
	return st
}

// Restart is a clean restart of the program: DB is closed and the file
// opened again.
func (st *Store) Restart(t testing.TB) {
	t.Helper()
	ctx, cancel := kitContext()
	defer cancel()
	if err := st.DB.Close(ctx); err != nil {
		t.Fatalf("bolttabletest: Restart: close: %v", err)
	}
	st.open(t)
}

// Crash is a restart after a kill: Crash on the current handle, then an
// open that finds the file as the kill left it.
func (st *Store) Crash(t testing.TB) {
	t.Helper()
	Crash(t, st.DB)
	st.open(t)
}

func (st *Store) open(t testing.TB) {
	t.Helper()
	ctx, cancel := kitContext()
	defer cancel()
	db, err := bolttable.Open(ctx, st.Path, st.Schema, st.Options)
	if err != nil {
		t.Fatalf("bolttabletest: Open: %v", err)
	}
	st.DB = db
}

// Crash stops db as a process killed after its last durable commit would
// stop: it admits no further call (each answers ErrClosed), waits a bounded
// time for the calls in flight to end, drops every OnCommit and AfterCommit
// delivery not yet started, then closes the engine, the descriptors and the
// lease, which releases the locks as a process exit does. Pending temporary
// files stay for the next writable open's clean-up. A wait past two minutes
// fails the test naming each holder.
func Crash(t testing.TB, db *bolttable.DB) {
	t.Helper()
	if err := seam.Crash(db, crashWait); err != nil {
		t.Fatalf("bolttabletest: Crash: %v", err)
	}
}

// kitContext is a context of kitWait for the kit's own opens and closes;
// it outlives the test's context, which t.Cleanup already sees cancelled.
func kitContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), kitWait)
}
