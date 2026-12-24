package bolttable_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

type person struct {
	Name string `json:"name"`
	Mail string `json:"mail"`
}

// people is an app's schema, with is lists and counter once grown.
type people struct {
	schema *bolttable.Schema
	table  *bolttable.Table[uint64, person]
	byName *bolttable.Index[uint64, person]
	byMail *bolttable.Index[uint64, person]
	count  *bolttable.Counter[uint64, person]
}

func newPeople(grown bool) people {
	var p people
	p.schema = bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(p.schema.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	p.table = bolttable.Must(bolttable.DefineTable(ns, 'p', "people", bolttable.Uint64Key{},
		bolttable.JSON[person](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.people"}))
	if !grown {
		return p
	}
	by := func(field func(*person) string) func(uint64, *person) ([]bolttable.Entry, error) {
		return func(_ uint64, v *person) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(field(v))}}, nil
		}
	}
	p.byName = bolttable.Must(bolttable.DefineIndex(p.table, "name", bolttable.IndexOptions{Revision: "a"}, by(func(v *person) string { return v.Name })))
	p.byMail = bolttable.Must(bolttable.DefineIndex(p.table, "mail", bolttable.IndexOptions{Revision: "a", Unique: true}, by(func(v *person) string { return v.Mail })))
	p.count = bolttable.Must(bolttable.DefineCounter(p.table, "count", bolttable.CounterOptions{Revision: "a"},
		func(uint64, *person) (int64, error) { return 1, nil }))
	return p
}

func (p people) open(t *testing.T, path string) (*bolttable.DB, error) {
	t.Helper()
	return bolttable.Open(t.Context(), path, p.schema, bolttable.Options{Name: "app"})
}

func (p people) add(t *testing.T, db *bolttable.DB, v person) (id uint64) {
	t.Helper()
	err := db.Update(t.Context(), func(tx *bolttable.Tx) (err error) {
		if id, err = p.table.NextID(tx); err != nil {
			return err
		}
		return p.table.Put(tx, id, &v)
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (p people) rows(t *testing.T, db *bolttable.DB) map[uint64]person {
	t.Helper()
	out := map[uint64]person{}
	err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		for id := range uint64(20) {
			v, found, err := p.table.Get(r, id)
			if err != nil {
				return err
			}
			if found {
				out[id] = v
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// oldPeople makes a store of the first form: people 1 to 4 of 5 added, so
// 5 is the highest number given out and no row holds it. The mail of person
// n is mail(n).
func oldPeople(t *testing.T, mail func(n int) string) (path string, rows map[uint64]person) {
	t.Helper()
	p := newPeople(false)
	path = filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, p.schema, bolttable.Options{Name: "app"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for n := 1; n <= 5; n++ {
		p.add(t, db, person{Name: fmt.Sprintf("name %d", (6-n)/2), Mail: mail(n)})
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { _, err := p.table.Delete(tx, 5); return err }); err != nil {
		t.Fatal(err)
	}
	rows = p.rows(t, db)
	closeDB(t, db)
	if len(rows) != 4 {
		t.Fatalf("the old store holds %d rows, want 4", len(rows))
	}
	return path, rows
}

func ownMail(n int) string { return fmt.Sprintf("%d@example.com", 9-n) }

// checkGrown requires db, open under the grown schema, to hold rows with
// every list and the counter true to them.
func checkGrown(t *testing.T, p people, db *bolttable.DB, rows map[uint64]person) {
	t.Helper()
	if got := p.rows(t, db); !maps.Equal(got, rows) {
		t.Errorf("rows %v, want %v", got, rows)
	}
	err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		if n, err := p.count.Total(r); err != nil || n != int64(len(rows)) {
			t.Errorf("the counter says %d, %v, want %d", n, err, len(rows))
		}
		for id, v := range rows {
			hit, found, err := p.byMail.Lookup(r, []byte(v.Mail))
			if err != nil || !found || hit.RowKey != id {
				t.Errorf("mail %q finds %v %v, %v, want %d", v.Mail, hit.RowKey, found, err, id)
			}
		}
		return nil
	})
	if err != nil {
		t.Error(err)
	}
	// A changed name must find its old entry in the list built by the update.
	for id, v := range rows {
		v.Name += "!"
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return p.table.Put(tx, id, &v) }); err != nil {
			t.Errorf("changing row %d: %v", id, err)
		}
	}
}

// copyNumbers lists the numbers of the copies the opens of path took,
// newest first.
func copyNumbers(t *testing.T, path string) []int {
	t.Helper()
	copies, err := bolttable.Copies(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out []int
	for _, c := range copies {
		if c.Generation != "" {
			t.Errorf("copy %s is an install's copy", c.Path)
		}
		out = append(out, c.N)
	}
	return out
}

func TestSecondFileAddsListsAndKeepsNumbers(t *testing.T) {
	path, rows := oldPeople(t, ownMail)
	t.Cleanup(bolttable.SetSortBytes(1)) // every entry is a run of its own
	p := newPeople(true)
	db, err := p.open(t, path)
	if err != nil {
		t.Fatal(err)
	}
	checkGrown(t, p, db, rows)
	if id := p.add(t, db, person{Name: "new", Mail: "new@example.com"}); id != 6 {
		t.Errorf("the first new record got number %d, want 6: 5 was given out before the update", id)
	}
	closeDB(t, db)

	db, err = p.open(t, path) // nothing left to update
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	if n := copyNumbers(t, path); !slices.Equal(n, []int{1}) {
		t.Fatalf("copies %v, want the one the update left", n)
	}

	copies, err := bolttable.Copies(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(copies[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	back := filepath.Join(t.TempDir(), "x.db")
	if err := os.WriteFile(back, b, 0o600); err != nil {
		t.Fatal(err)
	}
	old := newPeople(false)
	db, err = old.open(t, back)
	if err != nil {
		t.Fatalf("the older program on the file from before the update: %v", err)
	}
	if got := old.rows(t, db); !maps.Equal(got, rows) {
		t.Errorf("the file from before the update holds %v, want %v", got, rows)
	}
	closeDB(t, db)
}

func TestSecondFileRefusesRepeatedKeys(t *testing.T) {
	path, _ := oldPeople(t, func(n int) string { return fmt.Sprintf("%d@example.com", n/3) })
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bolttable.SetSortBytes(1 << 20))
	db, err := newPeople(true).open(t, path)
	if err == nil {
		closeDB(t, db)
	}
	if !errors.Is(err, bolttable.ErrUpgradeBlocked) {
		t.Fatalf("the open answers %v, want ErrUpgradeBlocked", err)
	}
	t.Log(err)
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Error("the refused update changed the live file")
	}
	if n := copyNumbers(t, path); len(n) != 0 {
		t.Errorf("the refused update left copies %v", n)
	}
}

func TestSecondFileEndedInTheSwap(t *testing.T) {
	for _, at := range []string{"link", "rename", "serve"} {
		t.Run(at, func(t *testing.T) {
			path, rows := oldPeople(t, ownMail)
			t.Cleanup(bolttable.SetSortBytes(1 << 20))
			cut := errors.New("cut")
			bolttable.SetSwapHook(func(step string) error {
				if step == at {
					return cut
				}
				return nil
			})
			t.Cleanup(func() { bolttable.SetSwapHook(nil) })
			p := newPeople(true)
			if db, err := p.open(t, path); !errors.Is(err, cut) {
				if err == nil {
					closeDB(t, db)
				}
				t.Fatalf("the open answers %v, want the cut", err)
			}
			bolttable.SetSwapHook(nil)

			db, err := p.open(t, path)
			if err != nil {
				t.Fatalf("the next open: %v", err)
			}
			defer closeDB(t, db)
			checkGrown(t, p, db, rows)
			live, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			copies, err := bolttable.Copies(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(copies) != 1 {
				t.Errorf("%d copies, want 1", len(copies))
			}
			for _, c := range copies {
				fi, err := os.Stat(c.Path)
				if err != nil {
					t.Fatal(err)
				}
				if os.SameFile(fi, live) {
					t.Errorf("copy %d is the live file under a second name", c.N)
				}
			}
		})
	}
}

// The older program goes on with the live file after an update that ended
// before its rename: the second name must go, or its writes change the copy.
func TestSecondFileAliasGoesWithTheOlderProgram(t *testing.T) {
	path, rows := oldPeople(t, ownMail)
	t.Cleanup(bolttable.SetSortBytes(1 << 20))
	cut := errors.New("cut")
	bolttable.SetSwapHook(func(step string) error {
		if step == "rename" {
			return cut
		}
		return nil
	})
	t.Cleanup(func() { bolttable.SetSwapHook(nil) })
	if _, err := newPeople(true).open(t, path); !errors.Is(err, cut) {
		t.Fatalf("the open answers %v, want the cut", err)
	}
	if n := copyNumbers(t, path); len(n) != 1 {
		t.Fatalf("copies %v after the cut, want the second name", n)
	}
	old := newPeople(false)
	db, err := old.open(t, path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	if got := old.rows(t, db); !maps.Equal(got, rows) {
		t.Errorf("rows %v, want %v", got, rows)
	}
	if n := copyNumbers(t, path); len(n) != 0 {
		t.Errorf("copies %v, want none: the one left is the live file", n)
	}
}
