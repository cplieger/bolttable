package bolttabletest_test

import (
	"context"
	"errors"
	"os"
	"slices"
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
	items, err := bolttable.DefineTable(ns, "items", bolttable.Uint64Key{}, bolttable.JSON[item](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.items"})
	if err != nil {
		t.Fatal(err)
	}
	return s, items
}

// watchdog bounds every wait a correct run ends long before; it is never
// a verdict.
const watchdog = 2 * time.Minute

func deadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), watchdog)
	t.Cleanup(cancel)
	return ctx
}

func put(t *testing.T, db *bolttable.DB, items *bolttable.Table[uint64, item], k uint64) {
	t.Helper()
	if err := db.Update(deadline(t), func(tx *bolttable.Tx) error { return items.Put(tx, k, &item{N: int(k)}) }); err != nil {
		t.Fatalf("put %d: %v", k, err)
	}
}

// rows answers which of keys the store holds.
func rows(t *testing.T, db *bolttable.DB, items *bolttable.Table[uint64, item], keys ...uint64) []uint64 {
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
func rollbackOne(t *testing.T, db *bolttable.DB, items *bolttable.Table[uint64, item], k uint64) {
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

func viewNothing(*bolttable.ReadTx) error { return nil }

func TestCrashKeepsLastCommit(t *testing.T) {
	s, items := storeFixture(t)
	st := bolttabletest.NewStore(t, s, bolttable.Options{})
	put(t, st.DB, items, 1)
	put(t, st.DB, items, 2)
	rollbackOne(t, st.DB, items, 3)
	db := st.DB
	bolttabletest.Crash(t, db)
	if err := db.View(deadline(t), viewNothing); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("View after Crash answered %v, want ErrClosed", err)
	}
	wantLeaseFree(t, st.Path)
	next, err := bolttable.Open(deadline(t), st.Path, s, st.Options)
	if err != nil {
		t.Fatalf("the next open: %v", err)
	}
	defer func() { _ = next.Close(deadline(t)) }()
	if got := rows(t, next, items, 1, 2, 3); !slices.Equal(got, []uint64{1, 2}) {
		t.Errorf("the next open holds %v, want [1 2]", got)
	}
}

func TestCrashDropsWaitingDeliveries(t *testing.T) {
	s, items := storeFixture(t)
	entered, unblock := make(chan struct{}), make(chan struct{})
	var second atomic.Bool
	st := bolttabletest.NewStore(t, s, bolttable.Options{OnCommit: func(_ context.Context, c []bolttable.Change) {
		if k, _ := items.ParseKey(c[0].Key); k == 1 {
			close(entered)
			<-unblock
			return
		}
		second.Store(true)
	}})
	db := st.DB
	write := func(k uint64) <-chan error {
		done := make(chan error, 1)
		go func() {
			done <- db.Update(deadline(t), func(tx *bolttable.Tx) error { return items.Put(tx, k, &item{N: int(k)}) })
		}()
		return done
	}
	one := write(1)
	<-entered
	two := write(2)
	waitFor(t, "the second commit", func() bool { return len(rows(t, db, items, 2)) == 1 })
	crashed := make(chan struct{})
	go func() {
		defer close(crashed)
		bolttabletest.Crash(t, db)
	}()
	waitFor(t, "the crash to close admission", func() bool { return errors.Is(db.View(deadline(t), viewNothing), bolttable.ErrClosed) })
	close(unblock)
	<-crashed
	if err := errors.Join(<-one, <-two); err != nil {
		t.Errorf("the committed writes answered %v", err)
	}
	if second.Load() {
		t.Error("the delivery not yet started ran")
	}
	wantLeaseFree(t, st.Path)
}

func TestCrashPastItsWaitFails(t *testing.T) {
	defer bolttabletest.SetCrashWait(200 * time.Millisecond)()
	s, _ := storeFixture(t)
	db := bolttabletest.NewStore(t, s, bolttable.Options{}).DB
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

func TestStoreRestartAndCrashOpenAgain(t *testing.T) {
	s, items := storeFixture(t)
	st := bolttabletest.NewStore(t, s, bolttable.Options{})
	if fi, err := os.Stat(st.Path); err != nil || !fi.Mode().IsRegular() {
		t.Errorf("the path holds no data file: %v", err)
	}
	if st.Options.Name != "bolttabletest" || st.Schema != s {
		t.Errorf("the Store holds Name %q and its schema %v, want bolttabletest and the schema given", st.Options.Name, st.Schema == s)
	}
	if r, err := st.DB.Report(deadline(t)); err != nil || !r.New {
		t.Errorf("NewStore's Report = %+v, %v, want a new store", r, err)
	}
	put(t, st.DB, items, 1)
	for name, again := range map[string]func(testing.TB){"Restart": st.Restart, "Crash": st.Crash} {
		before := st.DB
		again(t)
		if err := before.View(deadline(t), viewNothing); st.DB == before || !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("%s: the previous handle answered %v, want a fresh one and ErrClosed", name, err)
		}
		if r, err := st.DB.Report(deadline(t)); err != nil || r.New {
			t.Errorf("%s: Report = %+v, %v, want the store found", name, r, err)
		}
		if _, err := bolttable.TryLockPath(st.Path, nil); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("%s: TryLockPath while the fresh handle serves answered %v, want ErrLocked", name, err)
		}
		if got := rows(t, st.DB, items, 1); len(got) != 1 {
			t.Errorf("%s: the fresh handle holds %v, want the committed row", name, got)
		}
	}
}

func TestStoreFailuresFailTheTest(t *testing.T) {
	s, _ := storeFixture(t)
	r := record(t, func(tb testing.TB) { bolttabletest.NewStore(tb, s, bolttable.Options{LockWait: -1}) })
	wantFail(t, "refused options", r, "LockWait")
}
