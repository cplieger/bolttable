package bolttable_test

import (
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

type user struct {
	Meta   map[string]string `json:"meta,omitempty"`
	Email  string            `json:"email,omitempty"`
	Name   string            `json:"name,omitempty"`
	Secret string            `json:"-"`
	Tags   []string          `json:"tags,omitempty"`
}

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

func createWith(t *testing.T, o bolttable.Options, define func(ns *bolttable.Namespace)) (*bolttable.DB, string) {
	t.Helper()
	s := mustSchema(t, "app")
	define(mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, o, nil)
	closeAtEnd(t, wantStore(t, db, err))
	return db, path
}

func newFixture(t *testing.T) *fixture { return fixtureWith(t, storeOptions()) }

func fixtureWith(t *testing.T, o bolttable.Options) *fixture {
	t.Helper()
	f := &fixture{}
	f.db, f.path = createWith(t, o, func(ns *bolttable.Namespace) { declareFixture(t, f, ns) })
	return f
}

func declareFixture(t *testing.T, f *fixture, ns *bolttable.Namespace) {
	t.Helper()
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
}

func view(t *testing.T, db *bolttable.DB, fn func(r *bolttable.ReadTx)) {
	t.Helper()
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		fn(r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func wantClean(t *testing.T, db *bolttable.DB) {
	t.Helper()
	view(t, db, func(r *bolttable.ReadTx) {
		if err := bolttable.CheckStructure(r); err != nil {
			t.Errorf("structure: %v", err)
		}
	})
}

type writePath struct {
	run  func(t *testing.T, f *fixture)
	name string
}

// Register new write paths from their test files' init functions so the
// structure check exercises them.
var writePaths []writePath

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
