package bolttable_test

import (
	"errors"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// thing is what a store of thingStore holds; the other types are what a
// build that changed it without raising the table's form declares.
type (
	thing struct {
		Name string `json:"name"`
		Size int    `json:"size"`
	}
	thingLess struct {
		Name string `json:"name"`
	}
	thingOther struct {
		Name string `json:"name"`
		Size string `json:"size"`
	}
	thingMore struct {
		Name string `json:"name"`
		Size int    `json:"size"`
		Note string `json:"note"`
	}
)

// thingStructures are the structures over the table of things that keep
// more than a list: a unique list and a cascade into the table of parts.
type thingStructures struct{ unique, cascade bool }

func declareThings[V any](t *testing.T, st thingStructures) (*bolttable.Schema, *bolttable.Table[string, V]) {
	t.Helper()
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	things := bolttable.Must(bolttable.DefineTable(ns, "things", bolttable.StringKey{}, bolttable.JSON[V](), bolttable.TableOptions{ID: "app.things"}))
	parts := bolttable.Must(bolttable.DefineTable(ns, "parts", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "app.parts"}))
	if st.unique {
		defineIndex(t, things, "by_key", true, func(k string, _ *V) ([]bolttable.Entry, error) { return []bolttable.Entry{{Key: []byte(k)}}, nil })
	}
	if st.cascade {
		noErr(t, bolttable.DefineCascadePrefix(things, parts, "parts", itemPrefix))
	}
	return s, things
}

// thingStore makes a closed store of rows with the structures st.
func thingStore(t *testing.T, st thingStructures, rows map[string]thing) string {
	t.Helper()
	s, things := declareThings[thing](t, st)
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := createStore(t.Context(), path, s, storeOptions(), func(tx *bolttable.Tx) error {
		for k, v := range rows {
			if err := things.Put(tx, k, &v); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

func thingSchema[V any](t *testing.T) *bolttable.Schema {
	s, _ := declareThings[V](t, thingStructures{})
	return s
}

// formRefusals are builds that read a stored table otherwise than it was
// written while they name the same form.
var formRefusals = []struct {
	name   string
	stored thingStructures
	build  func(t *testing.T) *bolttable.Schema
	says   string
}{
	{"a stored field the build lacks", thingStructures{}, thingSchema[thingLess], "field size "},
	{"a field of another kind", thingStructures{}, thingSchema[thingOther], "field size "},
	{"a unique list the build lacks", thingStructures{unique: true}, thingSchema[thing], `unique list "by_key"`},
	{"a cascade the build lacks", thingStructures{cascade: true}, thingSchema[thing], `app.parts with it ("parts")`},
}

// refusedOpen answers the error of an open of path under s, which must
// change nothing beside path.
func refusedOpen(t *testing.T, path string, s *bolttable.Schema, logger *slog.Logger) error {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	o := storeOptions()
	o.Logger = logger
	db, err := bolttable.Open(t.Context(), path, s, o)
	closeIfOpen(t, db)
	sameTree(t, dir, before)
	return err
}

func TestFormDifferenceRefuses(t *testing.T) {
	for _, c := range formRefusals {
		t.Run(c.name, func(t *testing.T) {
			path := thingStore(t, c.stored, map[string]thing{"a": {Name: "x", Size: 1}})
			err := refusedOpen(t, path, c.build(t), nil)
			if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "app.things") || !strings.Contains(err.Error(), c.says) {
				t.Errorf("the open answers %v, want ErrUpgradeBlocked naming app.things and saying %s", err, c.says)
			}
		})
	}
}

func init() {
	for _, c := range formRefusals {
		storedBytesCases = append(storedBytesCases, storedBytesCase{"an open refused for " + c.name, func(t *testing.T, marker string, logger *slog.Logger) error {
			path := thingStore(t, c.stored, map[string]thing{marker: {Name: marker, Size: 1}})
			return refusedOpen(t, path, c.build(t), logger)
		}})
	}
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{"an update refused for a damaged record", func(t *testing.T, marker string, logger *slog.Logger) error {
			path := createContract(t, storedPair())
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":"` + marker + `","` + marker})
			grown := storedPair()
			grown.tables = append(grown.tables, ctable{ns: "app", id: "app.v"})
			return refusedOpen(t, path, grown.schema(t), logger)
		}},
	)
	for _, c := range []struct {
		name string
		rows func(marker string) map[string]string
		lock lockCase
	}{
		{"a step that fails", func(m string) map[string]string { return map[string]string{m: "fail"} }, lockCase{form: 2}},
		{"a step the build lacks", func(m string) map[string]string { return map[string]string{m: m} }, lockCase{form: 2, skipStep: 1}},
		{"two records on one key", func(m string) map[string]string { return map[string]string{"mo/" + m: m, "ro/" + m: m} }, lockCase{form: 3}},
	} {
		storedBytesCases = append(storedBytesCases, storedBytesCase{"an update refused for " + c.name, func(t *testing.T, marker string, _ *slog.Logger) error {
			_, err := openLocks(t, oldLocks(t, false, c.rows(marker)), c.lock)
			if err == nil {
				t.Error("the update went through, want it refused")
			}
			return err
		}})
	}
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{"an update refused for a member no type holds", func(t *testing.T, marker string, _ *slog.Logger) error {
			path := oldLocks(t, false, map[string]string{marker: "x"})
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				return tx.Bucket([]byte("app")).Bucket([]byte("app.locks")).Bucket([]byte("r")).Put(itemPrefix(marker), bolttable.SealRecord("app.locks", itemPrefix(marker), []byte(`{"note":"`+marker+`","`+marker+`":"`+marker+`"}`)))
			})
			_, err := openLocks(t, path, lockCase{form: 2})
			if err == nil {
				t.Error("the update went through, want it refused")
			}
			return err
		}},
		storedBytesCase{"an open refused for a newer form", func(t *testing.T, marker string, _ *slog.Logger) error {
			path := oldLocks(t, false, map[string]string{marker: marker})
			if _, err := openLocks(t, path, lockCase{form: 3}); err != nil {
				t.Fatal(err)
			}
			_, err := openLocks(t, path, lockCase{form: 2})
			if err == nil {
				t.Error("the older build opened the file, want it refused")
			}
			return err
		}},
	)
}

func TestFormGrowsWithoutAStep(t *testing.T) {
	rows := map[string]thing{"a": {Name: "x", Size: 1}, "b": {Name: "y", Size: 2}}
	path := thingStore(t, thingStructures{}, rows)
	s, things := declareThings[thingMore](t, thingStructures{})
	byName := defineIndex(t, things, "by_name", false, func(_ string, v *thingMore) ([]bolttable.Entry, error) {
		return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
	})
	size := defineCounter(t, things, "size", func(_ string, v *thingMore) (int64, error) { return int64(v.Size), nil })
	db := openSchema(t, path, s)
	got, listed := map[string]thing{}, map[string]string{}
	view(t, db, func(r *bolttable.ReadTx) {
		if err := things.Scan(r, bolttable.Range{}, func(k string, v *thingMore) (bool, error) {
			got[k] = thing{Name: v.Name, Size: v.Size}
			return true, nil
		}); err != nil {
			t.Error(err)
		}
		if err := byName.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[string]) (bool, error) {
			listed[h.RowKey] = string(h.IndexKey)
			return true, nil
		}); err != nil {
			t.Error(err)
		}
		if n, err := size.Total(r); err != nil || n != 3 {
			t.Errorf("the counter says %d, %v, want 3", n, err)
		}
	})
	if !maps.Equal(got, rows) {
		t.Errorf("rows %v, want %v", got, rows)
	}
	if want := map[string]string{"a": "x", "b": "y"}; !maps.Equal(listed, want) {
		t.Errorf("the list holds %v, want %v", listed, want)
	}
}

func TestUpdateKeepsATableTheBuildLacks(t *testing.T) {
	path := createContract(t, storedPair())
	rows := map[uint64]string{1: `{"n":1}`, 7: `{"n":7}`}
	putRows(t, path, "app", "app.u", rows)
	before := bolttable.DeclaredForms(storedPair().schema(t))["app.u"]
	build := storedPair()
	build.tables[1] = ctable{ns: "app", id: "app.v"}
	db, _ := openUnder(t, path, build, storeOptions())
	view(t, db, func(r *bolttable.ReadTx) {
		if after := bolttable.StoredForms(r)["app.u"]; after != before {
			t.Errorf("the table is described as %q, was %q", after, before)
		}
	})
	closeDB(t, db)
	if n := copyNumbers(t, path); len(n) != 1 {
		t.Fatalf("copies %v, want the one of an update", n)
	}
	db, tables := openUnder(t, path, storedPair(), storeOptions())
	for k := range rows {
		if !hasRow(t, db, tables["app.u"], k) {
			t.Errorf("row %d is gone", k)
		}
	}
}

func TestClearableGroupIsEmptiedUntilFilled(t *testing.T) {
	declare := func(format string) (*bolttable.Schema, *bolttable.Namespace, []*bolttable.Table[uint64, row]) {
		s := mustSchema(t, "app")
		ns := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.cache", Clearable: true})
		changed := bolttable.Must(bolttable.DefineTable(ns, "changed", bolttable.Uint64Key{}, otherFormat{rowCodec(), format}, bolttable.TableOptions{ID: "app.changed"}))
		return s, ns, []*bolttable.Table[uint64, row]{changed, mustTable(t, ns, "same", bolttable.TableOptions{ID: "app.same"})}
	}
	ids := []string{"app.cache"}
	wantReport := func(what string, db *bolttable.DB, emptied, toFill []string) {
		t.Helper()
		r, err := db.Report(t.Context())
		if err != nil || !slices.Equal(r.Emptied, emptied) || !slices.Equal(r.ToFill, toFill) {
			t.Errorf("%s: Emptied %q, ToFill %q, %v; want %q and %q", what, r.Emptied, r.ToFill, err, emptied, toFill)
		}
	}
	path := filepath.Join(t.TempDir(), "x.db")
	s, _, tables := declare("dev.app.first")
	db, err := createStore(t.Context(), path, s, storeOptions(), func(tx *bolttable.Tx) error {
		return errors.Join(tables[0].Put(tx, 9, &row{N: 1}), tables[1].Put(tx, 9, &row{N: 1}))
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)

	s, _, tables = declare("dev.app.second")
	db = openSchema(t, path, s)
	wantReport("the update", db, ids, ids)
	for _, tb := range tables {
		if hasRow(t, db, tb, 9) {
			t.Error("a table of the emptied namespace kept its row")
		}
	}
	closeDB(t, db)

	s, ns, tables := declare("dev.app.second")
	db = openSchema(t, path, s)
	wantReport("the next open", db, nil, ids)
	noErr(t, db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for _, tb := range tables {
			if id, err := tb.NextID(tx); err != nil || id != 10 {
				t.Errorf("the first number after the update is %d, %v, want 10", id, err)
			}
		}
		return tx.Filled(ns)
	}))
	wantReport("after Filled", db, nil, nil)
	closeDB(t, db)
	s, _, _ = declare("dev.app.second")
	wantReport("the open after Filled", openSchema(t, path, s), nil, nil)
}

// itemPrefix and itemOwns key an item's blob by the item's own key.
func itemPrefix(k string) []byte { return bolttable.StringKey{}.AppendKey(nil, k) }

// otherFormat is a codec under another name, as an app declares when it
// changes a layout.
type otherFormat struct {
	bolttable.Codec[row]
	format string
}

func (f otherFormat) Format() string { return f.format }
