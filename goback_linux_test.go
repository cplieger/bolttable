package bolttable_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// TestGoBackAfterARestore: going back takes the file from before the update
// also when a restore replaced the store since, whose own file is newer; the
// file it replaces stays, marked so.
func TestGoBackAfterARestore(t *testing.T) {
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 3, "before the update")
	cp := filepath.Join(t.TempDir(), "copy.db")
	if _, err := db.CopyTo(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	k.put(db, 4, 1, "the last of the old program")
	closeDB(t, db)
	old := *k
	k.declare(2)
	db = k.open("one") // the update
	k.put(db, 5, 1, "of the new program")
	closeDB(t, db)
	if _, err := bolttable.Restore(t.Context(), k.path, cp, k.s, k.options("one")); err != nil {
		t.Fatal(err)
	}
	c, err := bolttable.GoBack(t.Context(), k.path, nil)
	if err != nil || c.Replaced {
		t.Fatalf("GoBack = %+v, %v; want the file from before the update", c, err)
	}
	db = old.open("one")
	defer closeDB(t, db)
	view(t, db, func(r *bolttable.ReadTx) {
		_, last, err := old.rows.Get(r, 4)
		_, newer, err2 := old.rows.Get(r, 5)
		if err != nil || err2 != nil || !last || newer {
			t.Errorf("record 4 there: %v, record 5 there: %v, %v, %v; want the store as the old program left it", last, newer, err, err2)
		}
	})
	all, err := bolttable.Copies(k.path)
	replaced := 0
	for _, c := range all {
		if c.Replaced {
			replaced++
		}
	}
	if err != nil || replaced != 2 {
		t.Errorf("%d replaced files stay, %v; want the one of the restore and the one of the going back", replaced, err)
	}
}

// TestOpenWaitsForAReader: a Look that still reads does not make the start of
// the program fail.
func TestOpenWaitsForAReader(t *testing.T) {
	k := newSealedStore(t)
	db := k.open("one")
	closeDB(t, db)
	release := bolttable.HoldDataLock(t, k.path)
	time.AfterFunc(200*time.Millisecond, release)
	closeDB(t, k.open("one"))
}

// TestEndedRecordsGoAtOpen: a program that only runs for a moment removes
// ended records too.
func TestEndedRecordsGoAtOpen(t *testing.T) {
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	rows := bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[sealedRow](), bolttable.TableOptions{ID: "app.rows"}))
	count := bolttable.Must(bolttable.DefineCounter(rows, "all", bolttable.CounterOptions{}, func(uint64, *sealedRow) (int64, error) { return 1, nil }))
	start := time.Unix(1_000_000, 0)
	if err := bolttable.DefineEnd(rows, bolttable.EndOptions[uint64, sealedRow]{At: func(uint64, *sealedRow) time.Time { return start.Add(time.Hour) }}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "x.db")
	open := func(now time.Time) *bolttable.DB {
		o := storeOptions()
		o.Now = func() time.Time { return now }
		db, err := bolttable.Open(t.Context(), path, s, o)
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open(start)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return rows.Put(tx, 1, &sealedRow{"x"}) }); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	db = open(start.Add(2 * time.Hour))
	defer closeDB(t, db)
	view(t, db, func(r *bolttable.ReadTx) {
		if n, err := count.Total(r); err != nil || n != 0 {
			t.Errorf("%d records are stored after the open, %v; want none", n, err)
		}
	})
}
