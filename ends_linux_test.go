package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

type lease struct {
	Name string    `json:"name"`
	Held string    `json:"held"`
	Ends time.Time `json:"ends"`
}

// leases is a store whose leases end, each freeing the files it held.
type leases struct {
	db     *bolttable.DB
	leases *bolttable.Table[uint64, lease]
	files  *bolttable.Table[string, lease]
	byName *bolttable.Index[uint64, lease]
	byHeld *bolttable.Index[uint64, lease]
	count  *bolttable.Counter[uint64, lease]
	o      bolttable.Options
	schema *bolttable.Schema
	path   string

	mu    sync.Mutex
	now   time.Time
	ended []string
	keep  error
}

func (l *leases) clock() time.Time { l.mu.Lock(); defer l.mu.Unlock(); return l.now }
func (l *leases) pass(d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.now = l.now.Add(d)
}

func newLeases(t *testing.T) *leases {
	t.Helper()
	l := &leases{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC), schema: bolttable.Must(bolttable.NewSchema("app")), path: filepath.Join(t.TempDir(), "x.db")}
	ns := bolttable.Must(l.schema.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	l.leases = bolttable.Must(bolttable.DefineTable(ns, "leases", bolttable.Uint64Key{}, bolttable.JSON[lease](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.leases"}))
	l.files = bolttable.Must(bolttable.DefineTable(ns, "files", bolttable.StringKey{}, bolttable.JSON[lease](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.files"}))
	one := func(f func(*lease) string) func(uint64, *lease) ([]bolttable.Entry, error) {
		return func(_ uint64, v *lease) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(f(v))}}, nil
		}
	}
	l.byName = bolttable.Must(bolttable.DefineIndex(l.leases, "name", bolttable.IndexOptions{Unique: true, Revision: "1"}, one(func(v *lease) string { return v.Name })))
	l.byHeld = bolttable.Must(bolttable.DefineIndex(l.leases, "held", bolttable.IndexOptions{Revision: "1"}, one(func(v *lease) string { return v.Held })))
	l.count = bolttable.Must(bolttable.DefineCounter(l.leases, "all", bolttable.CounterOptions{Revision: "1"}, func(uint64, *lease) (int64, error) { return 1, nil }))
	if err := bolttable.DefineEnd(l.leases, bolttable.EndOptions[uint64, lease]{
		Revision: "1", At: func(_ uint64, v *lease) time.Time { return v.Ends },
		Ended: func(tx *bolttable.Tx, id uint64, v *lease) error {
			if l.keep != nil {
				return l.keep
			}
			if _, err := l.files.Delete(tx, v.Held); err != nil {
				return err
			}
			return tx.AfterCommit(func(context.Context) {
				l.mu.Lock()
				defer l.mu.Unlock()
				l.ended = append(l.ended, fmt.Sprint(id, " ", v.Name))
			})
		},
	}); err != nil {
		t.Fatal(err)
	}
	l.o = storeOptions()
	l.o.Now = l.clock
	l.open(t)
	return l
}

func (l *leases) open(t *testing.T) {
	t.Helper()
	db, err := bolttable.Open(t.Context(), l.path, l.schema, l.o)
	if err != nil {
		t.Fatal(err)
	}
	l.db = db
	t.Cleanup(func() { closeDB(t, db) })
}

// take gives id the lease name on file for d, no end when d is 0.
func (l *leases) take(t *testing.T, id uint64, name, file string, d time.Duration) error {
	t.Helper()
	v := &lease{Name: name, Held: file}
	if d > 0 {
		v.Ends = l.clock().Add(d)
	}
	return l.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := l.leases.Insert(tx, id, v); err != nil {
			return err
		}
		return l.files.Put(tx, file, v)
	})
}

// seen lists the leases every way of reading answers, and requires the ways to
// agree.
func (l *leases) seen(t *testing.T) []uint64 {
	t.Helper()
	var scanned, listed []uint64
	if err := l.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		if err := l.leases.Scan(r, bolttable.Range{}, func(id uint64, v *lease) (bool, error) {
			scanned = append(scanned, id)
			if hit, found, err := l.byName.Lookup(r, []byte(v.Name)); err != nil || !found || hit.RowKey != id {
				t.Errorf("Lookup of %s = %v, %v", v.Name, found, err)
			}
			return true, nil
		}); err != nil {
			return err
		}
		if err := l.byHeld.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) { listed = append(listed, h.RowKey); return true, nil }); err != nil {
			return err
		}
		for id := uint64(1); id < 10; id++ {
			if _, found, err := l.leases.Get(r, id); err != nil || found != slices.Contains(scanned, id) {
				t.Errorf("Get(%d) = %v, %v; Scan saw %v", id, found, err, scanned)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(listed)
	if !slices.Equal(scanned, listed) {
		t.Errorf("Scan answers %v, the index %v", scanned, listed)
	}
	return scanned
}

func (l *leases) held(t *testing.T) (n int) {
	t.Helper()
	if err := l.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return l.files.Scan(r, bolttable.Range{}, func(string, *lease) (bool, error) { n++; return true, nil })
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRecordsEnd(t *testing.T) {
	l := newLeases(t)
	for id, d := range map[uint64]time.Duration{1: time.Minute, 2: time.Hour, 3: 0} {
		if err := l.take(t, id, fmt.Sprint("n", id), fmt.Sprint("f", id), d); err != nil {
			t.Fatal(err)
		}
	}
	if got := l.seen(t); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("before any end = %v", got)
	}
	l.pass(time.Minute)
	if got := l.seen(t); !slices.Equal(got, []uint64{2, 3}) {
		t.Errorf("at the first one's end = %v, want it hidden at once", got)
	}
	if err := l.db.RemoveEnded(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := l.held(t); n != 2 {
		t.Errorf("%d files held, want the ended lease's freed in the same save", n)
	}
	if got := total(t, l.db, l.count); got != 2 {
		t.Errorf("counted %d", got)
	}
	l.mu.Lock()
	if !slices.Equal(l.ended, []string{"1 n1"}) {
		t.Errorf("heard of %v", l.ended)
	}
	l.mu.Unlock()
	view(t, l.db, func(r *bolttable.ReadTx) {
		if err := bolttable.CheckStructure(r); err != nil {
			t.Error(err)
		}
	})
}

// TestEndedRecordIsNotInTheWay: a write meets an ended record that is still
// stored as if it were gone, at its key and under its unique name.
func TestEndedRecordIsNotInTheWay(t *testing.T) {
	l := newLeases(t)
	if err := errors.Join(l.take(t, 1, "ann", "f1", time.Minute), l.take(t, 2, "bob", "f2", time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := l.take(t, 3, "ann", "f3", 0); !errors.Is(err, bolttable.ErrConflict) {
		t.Errorf("a taken name = %v, want ErrConflict", err)
	}
	l.keep = errors.New("not yet") // the cleaner removes nothing
	l.pass(time.Minute)
	if err := l.take(t, 3, "ann", "f3", 0); !errors.Is(err, l.keep) {
		t.Errorf("the app's refusal = %v", err)
	}
	l.keep = nil
	if err := l.take(t, 3, "ann", "f3", 0); err != nil {
		t.Errorf("the name of an ended record = %v", err)
	}
	if err := l.take(t, 2, "bea", "f2", 0); err != nil {
		t.Errorf("the key of an ended record = %v", err)
	}
	if err := l.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		deleted, err := l.leases.Delete(tx, 1)
		if deleted {
			t.Error("deleted a record that had ended")
		}
		return err
	}); err != nil {
		t.Error(err)
	}
	if got := l.seen(t); !slices.Equal(got, []uint64{2, 3}) || l.held(t) != 2 {
		t.Errorf("left = %v and %d files", got, l.held(t))
	}
}

// TestCleaner: ended records go by themselves, those of the time the app was
// off included.
func TestCleaner(t *testing.T) {
	l := newLeases(t)
	if err := l.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for id := uint64(1); id <= 500; id++ {
			if err := l.leases.Put(tx, id, &lease{Name: fmt.Sprint(id), Held: "f", Ends: l.clock().Add(time.Hour)}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, l.db)
	l.pass(2 * time.Hour)
	l.open(t)
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if total(t, l.db, l.count) == 0 {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("%d ended records are left", total(t, l.db, l.count))
		}
	}
}

func TestKeepNewestAndDeleteBefore(t *testing.T) {
	l := newLeases(t)
	for id := uint64(1); id <= 9; id++ {
		if err := l.take(t, id, fmt.Sprint(id), fmt.Sprint("f", id), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		n, err := l.leases.KeepNewest(tx, 6)
		if n != 3 {
			t.Errorf("KeepNewest deleted %d, want 3", n)
		}
		if err != nil {
			return err
		}
		if n, err = l.byHeld.DeleteBefore(tx, []byte("f8"), 3); n != 3 {
			t.Errorf("DeleteBefore deleted %d, want its bound 3", n)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := l.seen(t); !slices.Equal(got, []uint64{7, 8, 9}) {
		t.Errorf("left = %v", got)
	}
}
