package bolttable_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// flip changes the last byte of the record stored at key in table id of
// namespace ns and answers the record as it then is.
func flip(t *testing.T, path, ns, id string, key []byte) (stored []byte) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		rows := rowsOf(tx, ns, id)
		stored = bytes.Clone(rows.Get(key))
		stored[len(stored)-1] ^= 1
		return rows.Put(key, stored)
	})
	return stored
}

// dropping opens path under p with Options.DropDamaged.
func (p people) dropping(t *testing.T, path string) (*bolttable.DB, error) {
	t.Helper()
	return bolttable.Open(t.Context(), path, p.schema, bolttable.Options{Name: "app", DropDamaged: true})
}

func reportOf(t *testing.T, db *bolttable.DB) bolttable.Report {
	t.Helper()
	r, err := db.Report(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

type damagedLine struct {
	Table      string
	Key, Value []byte
}

func damagedLines(t *testing.T, path string) (out []damagedLine) {
	t.Helper()
	for line := range bytes.Lines(fileBytes(t, path)) {
		var l damagedLine
		if err := json.Unmarshal(line, &l); err != nil {
			t.Fatalf("line %q: %v", line, err)
		}
		out = append(out, l)
	}
	return out
}

func TestDamagedRecordRefusesUntilDropped(t *testing.T) {
	path, rows := oldPeople(t, ownMail)
	stored := flip(t, path, "app", "app.people", u64(2))
	before := fileBytes(t, path)
	db, err := newPeople(true).open(t, path)
	closeIfOpen(t, db)
	if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "holds 1 damaged record;") {
		t.Errorf("the update = %v, want ErrUpgradeBlocked counting one damaged record", err)
	}
	wantNoUpdate(t, path, before)

	p := newPeople(true)
	if db, err = p.dropping(t, path); err != nil {
		t.Fatal(err)
	}
	delete(rows, 2)
	r := reportOf(t, db)
	if r.Damaged != 1 || r.Copy != filepath.Join(copiesOf(path), "old-1") || filepath.Dir(r.DamagedFile) != copiesOf(path) {
		t.Errorf("Report = %+v, want one damaged record, the old file and the damaged file in copies/", r)
	}
	if !bytes.Equal(fileBytes(t, r.Copy), before) {
		t.Error("the copy is not the file from before")
	}
	got := damagedLines(t, r.DamagedFile)
	if len(got) != 1 || got[0].Table != "app.people" || !bytes.Equal(got[0].Key, u64(2)) || !bytes.Equal(got[0].Value, stored) {
		t.Errorf("the damaged file holds %+v, want the record as it was stored", got)
	}
	if m := mode(t, r.DamagedFile); m != 0o600 {
		t.Errorf("the damaged file is %v, want 0600", m)
	}
	checkGrown(t, p, db, rows)
	closeDB(t, db)
	if n := names(t, workOf(path)); len(n) != 0 {
		t.Errorf("work/ holds %v", n)
	}

	p = newPeople(true)
	if db, err = p.open(t, path); err != nil {
		t.Fatalf("the next open without the option: %v", err)
	}
	defer closeDB(t, db)
	if after := reportOf(t, db); after.Damaged != 0 || after.DamagedFile != "" || after.Copy != "" {
		t.Errorf("the next open's Report = %+v, want nothing dropped and nothing updated", after)
	}
	if _, err := os.Stat(r.DamagedFile); err != nil {
		t.Errorf("the damaged file after the next open: %v", err)
	}
}

func TestDropDamagedWithNothingDamaged(t *testing.T) {
	path, rows := oldPeople(t, ownMail)
	p := newPeople(false)
	db, err := p.dropping(t, path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	if r := reportOf(t, db); r.Damaged != 0 || r.DamagedFile != "" || r.Copy == "" {
		t.Errorf("Report = %+v, want no damaged record and the file written anew", r)
	}
	if got := p.rows(t, db); !maps.Equal(got, rows) {
		t.Errorf("rows %v, want %v", got, rows)
	}
	if n := names(t, copiesOf(path)); !slices.Equal(n, []string{"old-1"}) {
		t.Errorf("copies/ holds %v, want the old file alone", n)
	}
}

// A record that is whole and does not decode is no damage: no option drops it.
func TestWholeRecordThatDoesNotDecodeRefuses(t *testing.T) {
	path, _ := oldPeople(t, ownMail)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return peopleRows(tx).Put(u64(3), bolttable.SealRecord("app.people", u64(3), []byte("{not json")))
	})
	before := fileBytes(t, path)
	for name, open := range map[string]func(*testing.T, string) (*bolttable.DB, error){"an update": newPeople(true).open, "an open with DropDamaged": newPeople(true).dropping} {
		db, err := open(t, path)
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "cannot read 1 whole record;") {
			t.Errorf("%s = %v, want ErrUpgradeBlocked counting one whole record", name, err)
		}
		wantNoUpdate(t, path, before)
	}
}

// groupStore is the schema of a store with a kept table and one that can be
// fetched again, as grow, unless nil, changes the second.
type groupStore struct {
	schema       *bolttable.Schema
	kept, cached *bolttable.Table[string, row]
}

func newGroupStore(t *testing.T, form int, grow func(t *testing.T, cached *bolttable.Table[string, row])) groupStore {
	t.Helper()
	g := groupStore{schema: mustSchema(t, "app")}
	app := mustNamespace(t, g.schema, "app", bolttable.NamespaceOptions{ID: "app"})
	cache := mustNamespace(t, g.schema, "cache", bolttable.NamespaceOptions{ID: "cache", Clearable: true})
	g.kept = bolttable.Must(bolttable.DefineTable(app, "kept", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "app.kept"}))
	g.cached = bolttable.Must(bolttable.DefineTable(cache, "cached", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "cache.cached", Form: form}))
	if grow != nil {
		grow(t, g.cached)
	}
	return g
}

// stored makes a closed store of rows a and b in both tables.
func (g groupStore) stored(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := createStore(t.Context(), path, g.schema, storeOptions(), func(tx *bolttable.Tx) error {
		return errors.Join(g.kept.Put(tx, "a", &row{N: 1}), g.kept.Put(tx, "b", &row{N: 2}), g.cached.Put(tx, "a", &row{N: 3}), g.cached.Put(tx, "b", &row{N: 4}))
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

func listCached(entries func(string, *row) ([]bolttable.Entry, error)) func(*testing.T, *bolttable.Table[string, row]) {
	return func(t *testing.T, tb *bolttable.Table[string, row]) { defineIndex(t, tb, "by", true, entries) }
}

func stepCached(step func(string, *row) (string, *row, error)) func(*testing.T, *bolttable.Table[string, row]) {
	return func(t *testing.T, tb *bolttable.Table[string, row]) {
		if err := bolttable.DefineStep(tb, 1, bolttable.StringKey{}, rowCodec(), step); err != nil {
			t.Fatal(err)
		}
	}
}

// Whatever is wrong with the records of a namespace that can be fetched
// again empties it, and never keeps the store from opening.
func TestFaultyClearableGroupIsEmptied(t *testing.T) {
	byKey := func(k string, _ *row) ([]bolttable.Entry, error) { return []bolttable.Entry{{Key: []byte(k)}}, nil }
	for name, c := range map[string]struct {
		form  int
		grow  func(*testing.T, *bolttable.Table[string, row])
		spoil func(t *testing.T, path string)
	}{
		"a step that fails":      {form: 2, grow: stepCached(func(string, *row) (string, *row, error) { return "", nil, errors.New("cannot") })},
		"a step that panics":     {form: 2, grow: stepCached(func(string, *row) (string, *row, error) { panic("cannot") })},
		"two records on one key": {form: 2, grow: stepCached(func(_ string, v *row) (string, *row, error) { return "one", v, nil })},
		"a damaged record":       {grow: listCached(byKey), spoil: func(t *testing.T, path string) { flip(t, path, "cache", "cache.cached", itemPrefix("b")) }},
		"a whole record that does not decode": {grow: listCached(byKey), spoil: func(t *testing.T, path string) {
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				return rowsOf(tx, "cache", "cache.cached").Put(itemPrefix("b"), bolttable.SealRecord("cache.cached", itemPrefix("b"), []byte("{")))
			})
		}},
		"an index function that fails": {grow: listCached(func(string, *row) ([]bolttable.Entry, error) { return nil, errors.New("cannot") })},
		"a repeated unique key": {grow: listCached(func(string, *row) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte("one")}}, nil
		})},
	} {
		t.Run(name, func(t *testing.T) {
			path := newGroupStore(t, 1, nil).stored(t)
			if c.spoil != nil {
				c.spoil(t, path)
			}
			g := newGroupStore(t, max(c.form, 1), c.grow)
			db := openSchema(t, path, g.schema)
			want := []string{"cache"}
			if r := reportOf(t, db); !slices.Equal(r.Emptied, want) || !slices.Equal(r.ToFill, want) || r.Copy == "" {
				t.Errorf("Report = %+v, want cache emptied and to fill", r)
			} else {
				r.Emptied[0], r.ToFill[0] = "edited", "edited"
			}
			if again := reportOf(t, db); !slices.Equal(again.Emptied, want) || !slices.Equal(again.ToFill, want) {
				t.Errorf("Report = %+v after a caller's edit of another, want its own copy", again)
			}
			if !hasRow(t, db, g.kept, "a") || !hasRow(t, db, g.kept, "b") {
				t.Error("the kept namespace lost a row")
			}
			if hasRow(t, db, g.cached, "a") || hasRow(t, db, g.cached, "b") {
				t.Error("the emptied namespace holds a row")
			}
			wantClean(t, db)
		})
	}
}

// An update that starts again to empty a namespace keeps each damaged record
// once.
func TestDamagedRecordIsKeptOnceWhenTheUpdateStartsAgain(t *testing.T) {
	path := newGroupStore(t, 1, nil).stored(t)
	flip(t, path, "app", "app.kept", itemPrefix("b"))
	g := newGroupStore(t, 1, listCached(func(string, *row) ([]bolttable.Entry, error) { return nil, errors.New("cannot") }))
	o := storeOptions()
	o.DropDamaged = true
	db, err := bolttable.Open(t.Context(), path, g.schema, o)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	r := reportOf(t, db)
	if r.Damaged != 1 || len(damagedLines(t, r.DamagedFile)) != 1 || !slices.Equal(r.Emptied, []string{"cache"}) {
		t.Errorf("Report = %+v, want one damaged record, kept once, and cache emptied", r)
	}
	if n := names(t, copiesOf(path)); len(n) != 2 {
		t.Errorf("copies/ holds %v, want the old file and one damaged file", n)
	}
	if !hasRow(t, db, g.kept, "a") || hasRow(t, db, g.kept, "b") {
		t.Error("the kept table does not hold its undamaged row alone")
	}
}

// A table without its description, and a description without its table, are
// damage of the file: neither open takes the table for a new one.
func TestTableAndDescriptionStandTogether(t *testing.T) {
	for name, spoil := range map[string]func(tx *bbolt.Tx) error{
		"a table without its description": func(tx *bbolt.Tx) error {
			return tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("tables")).Delete([]byte("app.u"))
		},
		"a description without its table": func(tx *bbolt.Tx) error {
			return tx.Bucket([]byte("app")).DeleteBucket([]byte("app.u"))
		},
	} {
		for build, c := range map[string]struct {
			contract
			want bolttable.CorruptError
		}{
			"the build declares it": {storedPair(), bolttable.CorruptError{Namespace: "app", Table: "app.u", What: bolttable.CorruptManifest}},
			"the build does not":    {lacksU(), bolttable.CorruptError{Namespace: "bolttable", Table: "[*]", What: bolttable.CorruptManifest}},
		} {
			t.Run(name+", "+build, func(t *testing.T) {
				path := createContract(t, storedPair())
				writeEngine(t, path, spoil)
				before := fileBytes(t, path)
				db, err := bolttable.Open(t.Context(), path, c.schema(t), storeOptions())
				closeIfOpen(t, db)
				ro, rerr := bolttable.OpenReadOnly(t.Context(), path, c.schema(t), bolttable.ReadOptions{})
				if ro != nil {
					t.Error("OpenReadOnly answered a ReadDB")
					_ = ro.Close(closeContext(t))
				}
				for call, err := range map[string]error{"Open": err, "OpenReadOnly": rerr} {
					ce, ok := errors.AsType[*bolttable.CorruptError](err)
					if !ok || ce.Namespace != c.want.Namespace || ce.Table != c.want.Table || ce.What != c.want.What || ce.Key != "" || ce.RowKey != nil {
						t.Errorf("%s = %#v, want %#v", call, err, &c.want)
					}
				}
				wantNoUpdate(t, path, before)
			})
		}
	}
}
