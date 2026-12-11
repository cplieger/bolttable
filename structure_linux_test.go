package bolttable_test

import (
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// user is the write tests' row: each field may be omitted from its JSON,
// and Secret is never stored.
type user struct {
	Meta   map[string]string `json:"meta,omitempty"`
	Email  string            `json:"email,omitempty"`
	Name   string            `json:"name,omitempty"`
	Secret string            `json:"-"`
	Tags   []string          `json:"tags,omitempty"`
}

// fixture is a store with table app.users keyed by Uint64Key, a unique
// index by_email (key the email, projection the name), a non-unique index
// by_tag (one entry per tag), the counters count (one per row) and tags
// (a row's tag count), and table app.notes keyed by BytesKey, a user's
// key then a name, with its counter count and a prefix cascade from
// app.users.
type fixture struct {
	db      *bolttable.DB
	users   *bolttable.Table[uint64, user]
	notes   *bolttable.Table[[]byte, user]
	byEmail *bolttable.Index[uint64, user]
	byTag   *bolttable.Index[uint64, user]
	count   *bolttable.Counter[uint64, user]
	tags    *bolttable.Counter[uint64, user]
	path    string
}

func emailEntries(_ uint64, v *user) ([]bolttable.Entry, error) {
	if v.Email == "" {
		return nil, nil
	}
	return []bolttable.Entry{{Key: []byte(v.Email), Value: []byte(v.Name)}}, nil
}

func tagEntries(_ uint64, v *user) ([]bolttable.Entry, error) {
	out := make([]bolttable.Entry, 0, len(v.Tags))
	for _, tag := range v.Tags {
		out = append(out, bolttable.Entry{Key: []byte(tag)})
	}
	return out, nil
}

func usersTable(t *testing.T, ns *bolttable.Namespace) *bolttable.Table[uint64, user] {
	t.Helper()
	tb, err := bolttable.DefineTable(ns, 'u', "users", bolttable.Uint64Key{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.users"})
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func defineIndex[K, V any](t *testing.T, tb *bolttable.Table[K, V], name string, unique bool, fn func(K, *V) ([]bolttable.Entry, error)) *bolttable.Index[K, V] {
	t.Helper()
	ix, err := bolttable.DefineIndex(tb, name, bolttable.IndexOptions{Unique: unique, Revision: "1"}, fn)
	if err != nil {
		t.Fatal(err)
	}
	return ix
}

// createWith creates a store of schema app whose namespace app the define
// function fills, under o, and closes it when the test ends.
func createWith(t *testing.T, o bolttable.Options, define func(ns *bolttable.Namespace)) (*bolttable.DB, string) {
	t.Helper()
	s := mustSchema(t, "app")
	define(mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, o, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(closeContext(t)) })
	return db, path
}

func newFixture(t *testing.T) *fixture { return fixtureWith(t, storeOptions()) }

func fixtureWith(t *testing.T, o bolttable.Options) *fixture {
	t.Helper()
	f := &fixture{}
	f.db, f.path = createWith(t, o, func(ns *bolttable.Namespace) {
		f.users = usersTable(t, ns)
		f.byEmail = defineIndex(t, f.users, "by_email", true, emailEntries)
		f.byTag = defineIndex(t, f.users, "by_tag", false, tagEntries)
		f.count = defineCounter(t, f.users, "count", func(uint64, *user) (int64, error) { return 1, nil })
		f.tags = defineCounter(t, f.users, "tags", func(_ uint64, v *user) (int64, error) { return int64(len(v.Tags)), nil })
		var err error
		if f.notes, err = bolttable.DefineTable(ns, 'n', "notes", bolttable.BytesKey{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.notes"}); err != nil {
			t.Fatal(err)
		}
		defineCounter(t, f.notes, "count", func([]byte, *user) (int64, error) { return 1, nil })
		_, err = bolttable.DefineCascadePrefix(f.users, f.notes, "notes", u64, cascadeOptions[uint64, []byte, user]())
		mustCascade(t, err)
	})
	return f
}

// view runs fn in a View of db, failing the test on View's error.
func view(t *testing.T, db *bolttable.DB, fn func(r *bolttable.ReadTx)) {
	t.Helper()
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		fn(r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// wantClean fails the test unless db's indexes and counters hold exactly
// what its rows produce.
func wantClean(t *testing.T, db *bolttable.DB) {
	t.Helper()
	view(t, db, func(r *bolttable.ReadTx) {
		if err := bolttable.CheckStructure(r); err != nil {
			t.Errorf("structure: %v", err)
		}
	})
}

func u64(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }

// writePath is one arm of TestEveryWritePathKeepsStructureClean: run
// makes one kind of write on a seeded fixture. A unit that adds a write
// path appends its arm from its own test file's init function.
type writePath struct {
	run  func(t *testing.T, f *fixture)
	name string
}

var writePaths []writePath

// seedRows are the rows every write path starts from.
var seedRows = map[uint64]user{
	1: {Email: "a@x", Name: "a", Tags: []string{"t1", "t2"}},
	2: {Email: "b@x", Name: "b", Tags: []string{"t2"}},
	3: {Name: "c"},
}

func TestEveryWritePathKeepsStructureClean(t *testing.T) {
	for _, p := range writePaths {
		t.Run(p.name, func(t *testing.T) {
			f := newFixture(t)
			if err := f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				for k, v := range seedRows {
					if err := f.users.Put(tx, k, &v); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			wantClean(t, f.db)
			p.run(t, f)
			wantClean(t, f.db)
		})
	}
}
