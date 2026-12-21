package bolttabletest_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

type item struct {
	N int `json:"n"`
}

// storeFixture declares app.items under a fresh schema.
func storeFixture(t *testing.T) (*bolttable.Schema, *bolttable.Table[uint64, item]) {
	t.Helper()
	s, err := bolttable.NewSchema("app")
	if err != nil {
		t.Fatal(err)
	}
	ns, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"})
	if err != nil {
		t.Fatal(err)
	}
	items, err := bolttable.DefineTable(ns, 'i', "items", bolttable.Uint64Key{}, bolttable.JSON[item](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.items"})
	if err != nil {
		t.Fatal(err)
	}
	return s, items
}

// watchdog bounds each wait a test puts it on, which a correct run ends
// long before; it is never a verdict.
const watchdog = 2 * time.Minute

func deadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), watchdog)
	t.Cleanup(cancel)
	return ctx
}

type writable interface {
	Update(ctx context.Context, fn func(*bolttable.Tx) error) error
	View(ctx context.Context, fn func(*bolttable.ReadTx) error) error
}

func put(t *testing.T, db writable, items *bolttable.Table[uint64, item], k uint64) {
	t.Helper()
	if err := db.Update(deadline(t), func(tx *bolttable.Tx) error { return items.Put(tx, k, &item{N: int(k)}) }); err != nil {
		t.Fatalf("put %d: %v", k, err)
	}
}

// rows answers which of keys the store holds.
func rows(t *testing.T, db writable, items *bolttable.Table[uint64, item], keys ...uint64) []uint64 {
	t.Helper()
	var held []uint64
	err := db.View(deadline(t), func(r *bolttable.ReadTx) error {
		for _, k := range keys {
			_, found, err := items.Get(r, k)
			if err != nil {
				return err
			}
			if found {
				held = append(held, k)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return held
}

// wantLeaseFree checks that the crash released the path's lease.
func wantLeaseFree(t *testing.T, path string) {
	t.Helper()
	l, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Fatalf("TryLockPath after the crash: %v", err)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
}

// rollbackOne runs a write that fails after its Put, so nothing commits.
func rollbackOne(t *testing.T, db writable, items *bolttable.Table[uint64, item], k uint64) {
	t.Helper()
	boom := errors.New("boom")
	err := db.Update(deadline(t), func(tx *bolttable.Tx) error {
		if err := items.Put(tx, k, &item{N: int(k)}); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("the failing write answered %v, want boom", err)
	}
}

func TestCrashKeepsLastCommit(t *testing.T) {
	t.Run("a DB", func(t *testing.T) {
		s, items := storeFixture(t)
		db, path := bolttabletest.NewDB(t, s, bolttable.Options{})
		put(t, db, items, 1)
		put(t, db, items, 2)
		rollbackOne(t, db, items, 3)
		bolttabletest.Crash(t, db)
		if err := db.View(deadline(t), func(*bolttable.ReadTx) error { return nil }); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("View after Crash answered %v, want ErrClosed", err)
		}
		wantLeaseFree(t, path)
		next, err := bolttable.Open(deadline(t), path, s, bolttable.Options{Name: "t"})
		if err != nil {
			t.Fatalf("the next open: %v", err)
		}
		defer func() { _ = next.Close(deadline(t)) }()
		if got := rows(t, next, items, 1, 2, 3); len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Errorf("the next open holds %v, want [1 2]", got)
		}
	})
	t.Run("a Live", func(t *testing.T) {
		s, items := storeFixture(t)
		st := bolttabletest.NewStore(t, s, bolttable.Options{}, nil)
		l := st.Live
		put(t, l, items, 1)
		rollbackOne(t, l, items, 2)
		bolttabletest.Crash(t, l)
		if err := l.View(deadline(t), func(*bolttable.ReadTx) error { return nil }); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("View after Crash answered %v, want ErrClosed", err)
		}
		if err := l.Reopen(deadline(t)); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("Reopen after Crash answered %v, want ErrClosed", err)
		}
		wantLeaseFree(t, st.Path)
		next, err := bolttable.Open(deadline(t), st.Path, s, st.Options)
		if err != nil {
			t.Fatalf("the next open: %v", err)
		}
		defer func() { _ = next.Close(deadline(t)) }()
		if got := rows(t, next, items, 1, 2); len(got) != 1 || got[0] != 1 {
			t.Errorf("the next open holds %v, want [1]", got)
		}
	})
	t.Run("a call meanwhile and a delivery not yet started", func(t *testing.T) {
		s, items := storeFixture(t)
		entered, unblock := make(chan struct{}), make(chan struct{})
		var delivered sync.Map
		o := bolttable.Options{OnCommit: func(_ context.Context, c bolttable.Change) {
			delivered.Store(c.Rev, true)
			if c.Rev == 1 {
				close(entered)
				<-unblock
			}
		}}
		db, path := bolttabletest.NewDB(t, s, o)
		first := make(chan error, 1)
		go func() {
			first <- db.Update(deadline(t), func(tx *bolttable.Tx) error { return items.Put(tx, 1, &item{N: 1}) })
		}()
		<-entered
		second := make(chan error, 1)
		go func() {
			second <- db.Update(deadline(t), func(tx *bolttable.Tx) error { return items.Put(tx, 2, &item{N: 2}) })
		}()
		waitFor(t, "the second commit", func() bool {
			err := db.View(deadline(t), func(r *bolttable.ReadTx) error {
				_, found, err := items.Get(r, 2)
				if err == nil && !found {
					err = errors.New("not yet")
				}
				return err
			})
			return err == nil
		})
		crashed := make(chan struct{})
		go func() {
			defer close(crashed)
			bolttabletest.Crash(t, db)
		}()
		waitFor(t, "the crash to close admission", func() bool {
			err := db.View(deadline(t), func(*bolttable.ReadTx) error { return nil })
			return errors.Is(err, bolttable.ErrClosed)
		})
		close(unblock)
		<-crashed
		if err := <-first; err != nil {
			t.Errorf("the first write: %v", err)
		}
		if err := <-second; err != nil {
			t.Errorf("the second write: %v", err)
		}
		if _, ok := delivered.Load(uint64(2)); ok {
			t.Error("the delivery not yet started ran")
		}
		wantLeaseFree(t, path)
		next, err := bolttable.Open(deadline(t), path, s, bolttable.Options{Name: "t"})
		if err != nil {
			t.Fatalf("the next open: %v", err)
		}
		defer func() { _ = next.Close(deadline(t)) }()
		if got := rows(t, next, items, 1, 2); len(got) != 2 {
			t.Errorf("the next open holds %v, want both committed rows", got)
		}
	})
	t.Run("a holder kept past the wait", func(t *testing.T) {
		defer bolttabletest.SetCrashWait(200 * time.Millisecond)()
		s, _ := storeFixture(t)
		db, _ := bolttabletest.NewDB(t, s, bolttable.Options{})
		entered, unblock := make(chan struct{}), make(chan struct{})
		viewed := make(chan error, 1)
		go func() {
			viewed <- db.View(bolttable.WithLabel(deadline(t), "held-view"), func(*bolttable.ReadTx) error {
				close(entered)
				<-unblock
				return nil
			})
		}()
		<-entered
		r := record(t, func(tb testing.TB) { bolttabletest.Crash(tb, db) })
		close(unblock)
		if err := <-viewed; err != nil {
			t.Errorf("the held View: %v", err)
		}
		wantFail(t, "Crash past its wait", r, "held-view", "view")
	})
	t.Run("a Live's open refuses", func(t *testing.T) {
		s, _ := storeFixture(t)
		st := bolttabletest.NewStore(t, s, bolttable.Options{}, nil)
		db, release, err := st.Live.Pin(deadline(t))
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		r := record(t, func(tb testing.TB) { bolttabletest.Crash(tb, db) })
		wantFail(t, "Crash of a pinned DB", r, "invalid call")
	})
}

// waitFor polls cond, failing the test at the watchdog.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	end := time.Now().Add(watchdog)
	for !cond() {
		if time.Now().After(end) {
			t.Fatalf("%s never held", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// opening is one OnOpen call a setup's hook recorded.
type opening struct {
	live  *bolttable.Live
	cause bolttable.OpenCause
}

func TestStoreRestartRunsSetup(t *testing.T) {
	s, items := storeFixture(t)
	var mu sync.Mutex
	var seen []opening
	var setups atomic.Int32
	setup := func(l *bolttable.Live) error {
		setups.Add(1)
		return l.OnOpen(func(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, opening{live: l, cause: r.Cause})
			return nil
		})
	}
	last := func() opening {
		mu.Lock()
		defer mu.Unlock()
		if len(seen) == 0 {
			return opening{}
		}
		return seen[len(seen)-1]
	}
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(seen)
	}
	locked := func(t *testing.T, path string) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			l, err := bolttable.TryLockPath(path, nil)
			if err == nil {
				err = l.Release()
				if err == nil {
					err = errors.New("the lease was free")
				}
			}
			done <- err
		}()
		if err := <-done; !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath while the fresh handle serves answered %v, want ErrLocked", err)
		}
	}

	st := bolttabletest.NewStore(t, s, bolttable.Options{}, setup)
	if got := last(); count() != 1 || got.live != st.Live || got.cause != bolttable.OpenStart {
		t.Fatalf("NewStore's first open: %d hook calls, last %+v, want one on st.Live with OpenStart", count(), got)
	}
	put(t, st.Live, items, 1)

	first := st.Live
	st.Reopen(t)
	if got := last(); count() != 2 || got.live != first || st.Live != first || got.cause != bolttable.OpenReopen {
		t.Errorf("Reopen: %d hook calls, last %+v, want the same handle with OpenReopen", count(), got)
	}

	for _, step := range []struct {
		run  func(testing.TB)
		name string
	}{
		{name: "Restart", run: st.Restart},
		{name: "Crash", run: st.Crash},
	} {
		before, calls := st.Live, count()
		step.run(t)
		if got := last(); count() != calls+1 || got.live != st.Live || st.Live == before || got.cause != bolttable.OpenStart {
			t.Errorf("%s: %d new hook calls, last %+v, want one on a fresh handle with OpenStart", step.name, count()-calls, got)
		}
		if err := before.View(deadline(t), func(*bolttable.ReadTx) error { return nil }); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("%s: the previous handle answered %v, want ErrClosed", step.name, err)
		}
		locked(t, st.Path)
		if got := rows(t, st.Live, items, 1); len(got) != 1 {
			t.Errorf("%s: the fresh handle holds %v, want the committed row", step.name, got)
		}
	}
	if n := setups.Load(); n != 3 {
		t.Errorf("setup ran %d times, want once per handle (3)", n)
	}
}

func TestStoreFailuresFailTheTest(t *testing.T) {
	s, _ := storeFixture(t)
	refuse := errors.New("setup refused")
	r := record(t, func(tb testing.TB) {
		bolttabletest.NewStore(tb, s, bolttable.Options{}, func(*bolttable.Live) error { return refuse })
	})
	wantFail(t, "a failing setup", r, "setup refused")
	r = record(t, func(tb testing.TB) {
		bolttabletest.NewStore(tb, s, bolttable.Options{LockWait: -1}, nil)
	})
	wantFail(t, "refused options", r, "LockWait")
}

func TestNewDBCreatesWritableStore(t *testing.T) {
	s, items := storeFixture(t)
	db, path := bolttabletest.NewDB(t, s, bolttable.Options{})
	put(t, db, items, 7)
	if got := rows(t, db, items, 7); len(got) != 1 {
		t.Errorf("NewDB's DB holds %v, want the committed row", got)
	}
	if fi, err := os.Stat(path); err != nil || !fi.Mode().IsRegular() {
		t.Errorf("the path holds no data file: %v", err)
	}
	s2, _ := storeFixture(t)
	st := bolttabletest.NewStore(t, s2, bolttable.Options{}, nil)
	if got := st.Live.Name(); got != "bolttabletest" {
		t.Errorf("the Store's Live.Name is %q, want bolttabletest", got)
	}
	if st.Options.Name != "bolttabletest" {
		t.Errorf("the Store's Options hold Name %q, want bolttabletest", st.Options.Name)
	}
	if st.Schema != s2 || st.Live.Path() != st.Path {
		t.Error("the Store does not hold its schema and path")
	}
}
