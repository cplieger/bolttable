package bolttable_test

import (
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// contract is one build's declarations: namespaces, and tables whose keys
// are uint64 and whose values are row.
type contract struct {
	namespaces []cns
	tables     []ctable
}

// cns is a namespace of a contract; its name is its ID.
type cns struct {
	id        string
	clearable bool
}

// ctable is a table of a contract; its name is its ID and rev its value
// codec's revision.
type ctable struct {
	ns     string
	id     string
	rev    string
	prefix byte
}

// storedPair is the stored contract most cases change: app.t at prefix 1
// and app.u at prefix 2 in the durable namespace app.
func storedPair() contract {
	return contract{
		namespaces: []cns{{id: "app"}},
		tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "a"}},
	}
}

// clearable is storedPair with namespace app clearable.
func clearable() contract {
	c := storedPair()
	c.namespaces[0].clearable = true
	return c
}

// revised answers c with table id's value codec at revision rev, which no
// step leads to.
func (c contract) revised(id, rev string) contract {
	c.tables = slices.Clone(c.tables)
	for i := range c.tables {
		if c.tables[i].id == id {
			c.tables[i].rev = rev
		}
	}
	return c
}

// schema declares c under the schema name "app".
func (c contract) schema(t *testing.T) *bolttable.Schema {
	t.Helper()
	s, _ := c.declare(t)
	return s
}

// declare is schema with c's tables by ID.
func (c contract) declare(t *testing.T) (*bolttable.Schema, map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	s := mustSchema(t, "app")
	nss := map[string]*bolttable.Namespace{}
	for _, n := range c.namespaces {
		nss[n.id] = mustNamespace(t, s, n.id, bolttable.NamespaceOptions{ID: n.id, Clearable: n.clearable})
	}
	tables := map[string]*bolttable.Table[uint64, row]{}
	for _, d := range c.tables {
		tb, err := bolttable.DefineTable(nss[d.ns], d.prefix, d.id, bolttable.Uint64Key{}, bolttable.JSON[row](bolttable.JSONOptions{Revision: d.rev}), bolttable.TableOptions{ID: d.id})
		if err != nil {
			t.Fatalf("DefineTable(%q): %v", d.id, err)
		}
		tables[d.id] = tb
	}
	return s, tables
}

// createContract's store is closed when it returns.
func createContract(t *testing.T, c contract) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, c.schema(t), bolttable.Options{Name: "app"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// openUnder's DB closes when the test ends.
func openUnder(t *testing.T, path string, c contract, o bolttable.Options) (*bolttable.DB, map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	s, tables := c.declare(t)
	db, err := bolttable.Open(t.Context(), path, s, o)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closeAtEnd(t, db)
	return db, tables
}

// putRows writes each row's bytes under table id of namespace ns through
// the engine, keyed by its uint64 key.
func putRows(t *testing.T, path, ns, id string, rows map[uint64]string) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r"))
		for _, k := range slices.Sorted(maps.Keys(rows)) {
			if err := b.Put(u64(k), bolttable.SealRecord(id, u64(k), []byte(rows[k]))); err != nil {
				return err
			}
		}
		return nil
	})
}
