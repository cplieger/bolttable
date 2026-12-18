package bolttable_test

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// row is the value type of the declaration tests' tables.
type row struct {
	N int `json:"n"`
}

func rowCodec() bolttable.Codec[row] { return bolttable.JSON[row](bolttable.JSONOptions{}) }

// wantMisuse fails unless err matches ErrMisuse and its message holds each
// of names.
func wantMisuse(t *testing.T, what string, err error, names ...string) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("%s: err = %v, want ErrMisuse", what, err)
		return
	}
	for _, n := range names {
		if !strings.Contains(err.Error(), n) {
			t.Errorf("%s: %q does not name %q", what, err, n)
		}
	}
}

func mustSchema(t *testing.T, name string) *bolttable.Schema {
	t.Helper()
	s, err := bolttable.NewSchema(name)
	if err != nil {
		t.Fatalf("NewSchema(%q): %v", name, err)
	}
	return s
}

func mustNamespace(t *testing.T, s *bolttable.Schema, name string, o bolttable.NamespaceOptions) *bolttable.Namespace {
	t.Helper()
	ns, err := s.Namespace(name, o)
	if err != nil {
		t.Fatalf("Namespace(%q): %v", name, err)
	}
	return ns
}

func mustTable(t *testing.T, ns *bolttable.Namespace, prefix byte, name string, o bolttable.TableOptions) *bolttable.Table[uint64, row] {
	t.Helper()
	tb, err := bolttable.DefineTable(ns, prefix, name, bolttable.Uint64Key{}, rowCodec(), o)
	if err != nil {
		t.Fatalf("DefineTable(%q): %v", name, err)
	}
	return tb
}

// badIDs breaks each syntactic ID rule once.
var badIDs = []string{
	"", strings.Repeat("a", 129), "App", "1app", "a..b", ".a", "a.", "a b", "a/b", "é",
}

// Every refusal below runs on a schema of its own: a refused declaration
// poisons its schema, so a second one there would answer the first.
func TestDeclarationIDRules(t *testing.T) {
	t.Run("schema name", func(t *testing.T) {
		for _, id := range append(slices.Clone(badIDs), "bolttable", "bolttable.x") {
			_, err := bolttable.NewSchema(id)
			wantMisuse(t, "NewSchema "+id, err, `"`+id+`"`)
		}
		for _, id := range []string{"a", "grelot", strings.Repeat("a", 128), "a-b_c.d9", "bolttablex"} {
			if _, err := bolttable.NewSchema(id); err != nil {
				t.Errorf("NewSchema(%q): %v", id, err)
			}
		}
	})
	t.Run("namespace", func(t *testing.T) {
		for _, id := range append(slices.Clone(badIDs), "bolttable", "bolttable.x") {
			_, err := mustSchema(t, "app").Namespace("work", bolttable.NamespaceOptions{ID: id})
			wantMisuse(t, "namespace ID "+id, err, `"`+id+`"`, `"work"`)
		}
		for _, name := range badIDs {
			_, err := mustSchema(t, "app").Namespace(name, bolttable.NamespaceOptions{ID: "app.n"})
			wantMisuse(t, "namespace name "+name, err, `"`+name+`"`)
		}
		withWork := func(t *testing.T) *bolttable.Schema {
			s := mustSchema(t, "app")
			mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
			return s
		}
		_, err := withWork(t).Namespace("other", bolttable.NamespaceOptions{ID: "app.work"})
		wantMisuse(t, "duplicate namespace ID", err, `"app.work"`, `"other"`)
		_, err = withWork(t).Namespace("work", bolttable.NamespaceOptions{ID: "app.other"})
		wantMisuse(t, "duplicate namespace name", err, `"work"`)
	})
	t.Run("table", func(t *testing.T) {
		type fixture struct {
			s         *bolttable.Schema
			ns, other *bolttable.Namespace
		}
		fresh := func(t *testing.T) fixture {
			s := mustSchema(t, "app")
			return fixture{s, mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"}), mustNamespace(t, s, "other", bolttable.NamespaceOptions{ID: "app.other"})}
		}
		withTasks := func(t *testing.T) fixture {
			f := fresh(t)
			mustTable(t, f.ns, 1, "tasks", bolttable.TableOptions{ID: "app.work.tasks"})
			return f
		}
		for _, id := range append(slices.Clone(badIDs), "bolttable", "bolttable.x", "app", "apps.tasks", "other.tasks", "work.tasks") {
			_, err := bolttable.DefineTable(fresh(t).ns, 1, "tasks", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: id})
			wantMisuse(t, "table ID "+id, err, `"`+id+`"`, `"tasks"`)
		}
		for _, name := range badIDs {
			_, err := bolttable.DefineTable(fresh(t).ns, 1, name, bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.t"})
			wantMisuse(t, "table name "+name, err, `"`+name+`"`)
		}
		_, err := bolttable.DefineTable(withTasks(t).ns, 2, "jobs", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work"})
		wantMisuse(t, "table ID equal to a namespace's", err, `"app.work"`, `"jobs"`)
		_, err = bolttable.DefineTable(withTasks(t).other, 2, "jobs", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work.tasks"})
		wantMisuse(t, "duplicate table ID", err, `"app.work.tasks"`, `"jobs"`)
		_, err = withTasks(t).s.Namespace("third", bolttable.NamespaceOptions{ID: "app.work.tasks"})
		wantMisuse(t, "namespace ID equal to a table's", err, `"app.work.tasks"`, `"third"`)
		_, err = bolttable.DefineTable(withTasks(t).ns, 2, "tasks", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work.jobs"})
		wantMisuse(t, "duplicate table name", err, `"tasks"`)
		_, err = bolttable.DefineTable(withTasks(t).other, 1, "jobs", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.jobs"})
		wantMisuse(t, "duplicate prefix", err, `"jobs"`, `"tasks"`)
		f := withTasks(t)
		mustTable(t, f.other, 2, "tasks", bolttable.TableOptions{ID: "app.other.tasks"})
		mustTable(t, f.ns, 3, "a.b", bolttable.TableOptions{ID: "app.x_y-z"})
	})
	t.Run("index", func(t *testing.T) {
		type fixture struct {
			s         *bolttable.Schema
			tb, other *bolttable.Table[uint64, row]
		}
		entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
		o := bolttable.IndexOptions{Revision: "1"}
		fresh := func(t *testing.T) fixture {
			s := mustSchema(t, "app")
			ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
			return fixture{s, mustTable(t, ns, 1, "tasks", bolttable.TableOptions{ID: "app.work.tasks"}), mustTable(t, ns, 2, "jobs", bolttable.TableOptions{ID: "app.work.jobs"})}
		}
		withByN := func(t *testing.T) fixture {
			f := fresh(t)
			defineIndex(t, f.tb, "by_n", false, entries)
			return f
		}
		for _, name := range badIDs {
			_, err := bolttable.DefineIndex(fresh(t).tb, name, o, entries)
			wantMisuse(t, "index name "+name, err, `"`+name+`"`, `"app.work.tasks"`)
		}
		_, err := bolttable.DefineIndex(withByN(t).tb, "by_n", bolttable.IndexOptions{Unique: true, Revision: "2"}, entries)
		wantMisuse(t, "duplicate index name", err, `"by_n"`, `"app.work.tasks"`)
		if _, err := bolttable.DefineIndex(withByN(t).other, "by_n", o, entries); err != nil {
			t.Errorf("an index name another table's index holds: %v", err)
		}
		_, err = bolttable.DefineIndex(fresh(t).tb, "by_m", o, nil)
		wantMisuse(t, "nil entries function", err, `"by_m"`, `"app.work.tasks"`)
		_, err = bolttable.DefineIndex(nil, "by_m", o, entries)
		wantMisuse(t, "nil table", err, `"by_m"`)
		f := fresh(t)
		if err := f.s.Seal(); err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineIndex(f.tb, "by_m", o, entries)
		wantMisuse(t, "index after Seal", err, `"by_m"`, `"app.work.tasks"`)
	})
	t.Run("counter", func(t *testing.T) {
		type fixture struct {
			s         *bolttable.Schema
			tb, other *bolttable.Table[uint64, row]
		}
		weight := func(uint64, *row) (int64, error) { return 1, nil }
		o := bolttable.CounterOptions{Revision: "1"}
		fresh := func(t *testing.T) fixture {
			s := mustSchema(t, "app")
			ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
			return fixture{s, mustTable(t, ns, 1, "tasks", bolttable.TableOptions{ID: "app.work.tasks"}), mustTable(t, ns, 2, "jobs", bolttable.TableOptions{ID: "app.work.jobs"})}
		}
		withCount := func(t *testing.T) fixture {
			f := fresh(t)
			if _, err := bolttable.DefineCounter(f.tb, "count", o, weight); err != nil {
				t.Fatal(err)
			}
			return f
		}
		for _, name := range append(slices.Clone(badIDs), "g:x") {
			_, err := bolttable.DefineCounter(fresh(t).tb, name, o, weight)
			wantMisuse(t, "counter name "+name, err, `"`+name+`"`, `"app.work.tasks"`)
		}
		_, err := bolttable.DefineCounter(withCount(t).tb, "count", bolttable.CounterOptions{Revision: "2"}, weight)
		wantMisuse(t, "duplicate counter name", err, `"count"`, `"app.work.tasks"`)
		f := withCount(t)
		if _, err := bolttable.DefineCounter(f.other, "count", o, weight); err != nil {
			t.Errorf("a counter name another table's counter holds: %v", err)
		}
		if _, err := bolttable.DefineIndex(f.tb, "count", bolttable.IndexOptions{Revision: "1"}, func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }); err != nil {
			t.Errorf("an index named as a counter of its table: %v", err)
		}
		_, err = bolttable.DefineCounter(fresh(t).tb, "total", o, nil)
		wantMisuse(t, "nil weight function", err, `"total"`, `"app.work.tasks"`)
		_, err = bolttable.DefineCounter(nil, "total", o, weight)
		wantMisuse(t, "nil table", err, `"total"`)
		f = fresh(t)
		if err := f.s.Seal(); err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineCounter(f.tb, "total", o, weight)
		wantMisuse(t, "counter after Seal", err, `"total"`, `"app.work.tasks"`)
	})
	t.Run("cascade", func(t *testing.T) {
		type fixture struct {
			s                   *bolttable.Schema
			tasks, steps, notes *bolttable.Table[uint64, row]
			byTask, uniqueIx    *bolttable.Index[uint64, row]
		}
		entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
		prefix := func(k uint64) []byte { return u64(k) }
		owner := func(uint64, *row) (uint64, bool, error) { return 0, false, nil }
		ownerKey := func(uint64) (uint64, bool, error) { return 0, false, nil }
		o := bolttable.CascadeOptions[uint64, uint64, row]{Revision: "1"}
		fresh := func(t *testing.T) fixture {
			s := mustSchema(t, "app")
			ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
			other := mustNamespace(t, s, "other", bolttable.NamespaceOptions{ID: "app.other"})
			f := fixture{s: s}
			f.tasks = mustTable(t, ns, 1, "tasks", bolttable.TableOptions{ID: "app.work.tasks"})
			f.steps = mustTable(t, ns, 2, "steps", bolttable.TableOptions{ID: "app.work.steps"})
			f.notes = mustTable(t, other, 3, "notes", bolttable.TableOptions{ID: "app.other.notes"})
			f.byTask = defineIndex(t, f.steps, "by_task", false, entries)
			f.uniqueIx = defineIndex(t, f.steps, "by_slug", true, entries)
			return f
		}
		withSteps := func(t *testing.T) fixture {
			f := fresh(t)
			if _, err := bolttable.DefineCascadePrefix(f.tasks, f.steps, "steps", prefix, o); err != nil {
				t.Fatal(err)
			}
			return f
		}
		for _, name := range badIDs {
			f := fresh(t)
			_, err := bolttable.DefineCascadePrefix(f.tasks, f.steps, name, prefix, o)
			wantMisuse(t, "cascade name "+name, err, `"`+name+`"`, `"app.work.tasks"`)
		}
		f := withSteps(t)
		_, err := bolttable.DefineCascadeIndex(f.tasks, f.byTask, "steps", prefix, o)
		wantMisuse(t, "a cascade name taken in the parent's namespace", err, `"steps"`, `"app.work.tasks"`)
		f = withSteps(t)
		if _, err := bolttable.DefineCascadePrefix(f.notes, f.steps, "steps", prefix, o); err != nil {
			t.Errorf("a cascade name another namespace's cascade holds: %v", err)
		}
		both := bolttable.CascadeOptions[uint64, uint64, row]{Revision: "1", Owner: owner, OwnerKey: ownerKey}
		f = fresh(t)
		_, err = bolttable.DefineCascadePrefix(f.tasks, f.steps, "both", prefix, both)
		wantMisuse(t, "both Owner and OwnerKey", err, `"both"`, "Owner", "OwnerKey")
		f = fresh(t)
		_, err = bolttable.DefineCascadeIndex(f.tasks, f.uniqueIx, "unique", prefix, o)
		wantMisuse(t, "a unique via index", err, `"unique"`, "by_slug")
		f = fresh(t)
		_, err = bolttable.DefineCascadePrefix(f.tasks, f.steps, "noprefix", nil, o)
		wantMisuse(t, "nil prefix", err, `"noprefix"`)
		_, err = bolttable.DefineCascadePrefix((*bolttable.Table[uint64, row])(nil), fresh(t).steps, "noparent", prefix, o)
		wantMisuse(t, "nil parent", err, `"noparent"`)
		_, err = bolttable.DefineCascadePrefix(fresh(t).tasks, (*bolttable.Table[uint64, row])(nil), "nochild", prefix, o)
		wantMisuse(t, "nil child", err, `"nochild"`)
		_, err = bolttable.DefineCascadeIndex(fresh(t).tasks, (*bolttable.Index[uint64, row])(nil), "novia", prefix, o)
		wantMisuse(t, "nil via index", err, `"novia"`)
		t.Run("tables of two schemas poison only the parent's", func(t *testing.T) {
			parent := mustSchema(t, "app")
			foreign := mustTable(t, mustNamespace(t, parent, "work", bolttable.NamespaceOptions{ID: "app.work"}), 1, "tasks", bolttable.TableOptions{ID: "app.work.tasks"})
			child := fresh(t)
			_, err := bolttable.DefineCascadePrefix(foreign, child.steps, "foreign", prefix, o)
			if !errors.Is(err, bolttable.ErrMisuse) || !strings.Contains(err.Error(), `"foreign"`) {
				t.Fatalf("tables of two schemas: %v, want ErrMisuse naming the cascade", err)
			}
			if serr := parent.Seal(); !errors.Is(serr, err) {
				t.Errorf("the parent's Seal: %v, want the refusal %v", serr, err)
			}
			if serr := child.s.Seal(); serr != nil {
				t.Errorf("the child's Seal: %v, want nil", serr)
			}
		})
		f = fresh(t)
		if err := f.s.Seal(); err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineCascadePrefix(f.tasks, f.steps, "late", prefix, o)
		wantMisuse(t, "cascade after Seal", err, `"late"`, `"app.work.tasks"`)
	})
	t.Run("missing parts", func(t *testing.T) {
		fresh := func(t *testing.T) *bolttable.Namespace {
			return mustNamespace(t, mustSchema(t, "app"), "work", bolttable.NamespaceOptions{ID: "app.work"})
		}
		_, err := bolttable.DefineTable(nil, 1, "tasks", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "nil namespace", err, `"tasks"`)
		_, err = bolttable.DefineTable[uint64, row](fresh(t), 1, "tasks", nil, rowCodec(), bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "nil key codec", err, `"app.tasks"`)
		_, err = bolttable.DefineTable[uint64, row](fresh(t), 1, "tasks", bolttable.Uint64Key{}, nil, bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "nil value codec", err, `"app.tasks"`)
		var nilSchema *bolttable.Schema
		_, err = nilSchema.Namespace("work", bolttable.NamespaceOptions{ID: "app.work"})
		wantMisuse(t, "nil schema", err)
	})
	t.Run("zero values", func(t *testing.T) {
		var zero bolttable.Schema
		_, err := zero.Namespace("work", bolttable.NamespaceOptions{ID: "app.work"})
		wantMisuse(t, "Namespace of a zero Schema", err, `"work"`, "NewSchema")
		wantMisuse(t, "Seal of a zero Schema", zero.Seal(), "NewSchema")
		if got := zero.Tables(); len(got) != 0 {
			t.Errorf("Tables of a zero Schema = %v, want none", got)
		}
		_, err = bolttable.DefineTable(new(bolttable.Namespace), 1, "tasks", bolttable.Uint64Key{}, rowCodec(),
			bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "DefineTable in a zero Namespace", err, `"tasks"`, "Schema.Namespace")
	})
}

func TestMust(t *testing.T) {
	if got := bolttable.Must(7, nil); got != 7 {
		t.Errorf("Must(7, nil) = %d", got)
	}
	err := errors.New("declaration")
	defer func() {
		if r := recover(); r != err {
			t.Errorf("Must panicked with %v, want the error", r)
		}
	}()
	bolttable.Must(0, err)
}

// sealSchema declares one table of each kind TestSchemaSealEarly reports.
func sealSchema(t *testing.T) (*bolttable.Schema, []*bolttable.Table[uint64, row]) {
	t.Helper()
	s := mustSchema(t, "app")
	durable := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
	clearable := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.cache", Clearable: true})
	return s, []*bolttable.Table[uint64, row]{
		mustTable(t, durable, 7, "users", bolttable.TableOptions{ID: "app.kept.users", Silent: true}),
		mustTable(t, clearable, 3, "pages", bolttable.TableOptions{ID: "app.cache.pages", ClearGroup: "app.scan"}),
		mustTable(t, clearable, 9, "secrets", bolttable.TableOptions{ID: "app.cache.secrets", Sealed: true}),
	}
}

var sealSchemaInfo = []bolttable.TableInfo{
	{ID: "app.kept.users", Name: "users", Namespace: "app.kept", Prefix: 7, Silent: true},
	{ID: "app.cache.pages", Name: "pages", Namespace: "app.cache", Prefix: 3, Clearable: true, ClearGroup: "app.scan"},
	{ID: "app.cache.secrets", Name: "secrets", Namespace: "app.cache", Prefix: 9, Clearable: true, Sealed: true},
}

func TestSchemaSealEarly(t *testing.T) {
	s, tables := sealSchema(t)
	got := s.Tables()
	if !slices.Equal(got, sealSchemaInfo) {
		t.Fatalf("Tables() = %+v, want %+v", got, sealSchemaInfo)
	}
	got[0].Name = "changed"
	if s.Tables()[0].Name != "users" {
		t.Error("Tables() answers the schema's own slice")
	}
	for i, tb := range tables {
		if info, ok := s.Table(tb); !ok || info != sealSchemaInfo[i] {
			t.Errorf("Table(%s) = %+v, %v", sealSchemaInfo[i].ID, info, ok)
		}
	}
	otherSchema, otherTables := sealSchema(t)
	if _, ok := s.Table(otherTables[0]); ok {
		t.Error("Table of another schema's table answers true")
	}

	if err := s.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := s.Seal(); err != nil {
		t.Errorf("second Seal: %v", err)
	}
	ns, err := s.Namespace("late", bolttable.NamespaceOptions{ID: "app.late"})
	wantMisuse(t, "Namespace after Seal", err, "sealed")
	if ns != nil {
		t.Error("Namespace after Seal answered a namespace")
	}
	durable := mustNamespace(t, otherSchema, "late", bolttable.NamespaceOptions{ID: "app.late"})
	if err := otherSchema.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	_, err = bolttable.DefineTable(durable, 1, "rows", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.late.rows"})
	wantMisuse(t, "DefineTable after Seal", err, "sealed", `"app.late.rows"`)
	if len(otherSchema.Tables()) != len(sealSchemaInfo) {
		t.Error("a refused declaration after Seal changed Tables()")
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if !slices.Equal(s.Tables(), sealSchemaInfo) {
					t.Error("Tables() changed after Seal")
					return
				}
				if _, ok := s.Table(tables[1]); !ok {
					t.Error("Table answered false after Seal")
					return
				}
			}
		})
	}
	wg.Wait()
}

func TestSealOnceAnswersTheFirstResult(t *testing.T) {
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
	mustTable(t, ns, 1, "users", bolttable.TableOptions{ID: "app.kept.users", ClearGroup: "app.g"})
	first := s.Seal()
	wantMisuse(t, "first Seal", first, `"app.kept.users"`)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := s.Seal(); err != first {
				t.Errorf("a later Seal answered %v, want the first call's error", err)
			}
		})
	}
	wg.Wait()
	_, err := s.Namespace("late", bolttable.NamespaceOptions{ID: "app.late"})
	wantMisuse(t, "Namespace after a failed Seal", err, "sealed")
}

// sealRefusalOpen, when a platform's opens are built, runs an open over a
// schema that does not seal.
var sealRefusalOpen func(t *testing.T, s *bolttable.Schema)

func TestSealRefusesBadGroupsAndCycles(t *testing.T) {
	t.Run("group holds a kept table", func(t *testing.T) {
		s := mustSchema(t, "app")
		kept := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
		cache := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.cache", Clearable: true})
		mustTable(t, cache, 1, "pages", bolttable.TableOptions{ID: "app.cache.pages", ClearGroup: "app.scan"})
		mustTable(t, kept, 2, "users", bolttable.TableOptions{ID: "app.kept.users", ClearGroup: "app.scan"})
		wantMisuse(t, "Seal", s.Seal(), `"app.kept.users"`, `"app.scan"`)
		if sealRefusalOpen != nil {
			sealRefusalOpen(t, s)
		}
	})
	t.Run("group is not an ID", func(t *testing.T) {
		for _, group := range []string{"App", "a..b", "bolttable", strings.Repeat("g", 129)} {
			s := mustSchema(t, "app")
			cache := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.cache", Clearable: true})
			mustTable(t, cache, 1, "pages", bolttable.TableOptions{ID: "app.cache.pages", ClearGroup: group})
			wantMisuse(t, "Seal of group "+group, s.Seal(), `"app.cache.pages"`, `"`+group+`"`)
		}
	})
	t.Run("every refusal is named", func(t *testing.T) {
		s := mustSchema(t, "app")
		kept := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
		mustTable(t, kept, 1, "a", bolttable.TableOptions{ID: "app.kept.a", ClearGroup: "app.g"})
		mustTable(t, kept, 2, "b", bolttable.TableOptions{ID: "app.kept.b", ClearGroup: "Bad"})
		wantMisuse(t, "Seal", s.Seal(), `"app.kept.a"`, `"app.kept.b"`)
	})
	prefix := func(k uint64) []byte { return u64(k) }
	o := bolttable.CascadeOptions[uint64, uint64, row]{Revision: "1"}
	t.Run("cascade from a clearable table into a kept one", func(t *testing.T) {
		s := mustSchema(t, "app")
		kept := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
		cache := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.cache", Clearable: true})
		pages := mustTable(t, cache, 1, "pages", bolttable.TableOptions{ID: "app.cache.pages"})
		users := mustTable(t, kept, 2, "users", bolttable.TableOptions{ID: "app.kept.users"})
		feeds := mustTable(t, cache, 3, "feeds", bolttable.TableOptions{ID: "app.cache.feeds"})
		_, err := bolttable.DefineCascadePrefix(pages, users, "owned", prefix, o)
		mustCascade(t, err)
		_, err = bolttable.DefineCascadePrefix(users, feeds, "cached", prefix, o)
		mustCascade(t, err)
		err = s.Seal()
		wantMisuse(t, "Seal", err, `"owned"`, `"app.cache.pages"`, `"app.kept.users"`)
		if strings.Contains(err.Error(), `"cached"`) {
			t.Errorf("%v names the kept-to-clearable cascade, which seals", err)
		}
		if sealRefusalOpen != nil {
			sealRefusalOpen(t, s)
		}
	})
	t.Run("a cycle of three cascades", func(t *testing.T) {
		s := mustSchema(t, "app")
		ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
		a := mustTable(t, ns, 1, "a", bolttable.TableOptions{ID: "app.work.a"})
		b := mustTable(t, ns, 2, "b", bolttable.TableOptions{ID: "app.work.b"})
		c := mustTable(t, ns, 3, "c", bolttable.TableOptions{ID: "app.work.c"})
		d := mustTable(t, ns, 4, "d", bolttable.TableOptions{ID: "app.work.d"})
		for _, e := range []struct {
			from, to *bolttable.Table[uint64, row]
			name     string
		}{{a, b, "ab"}, {b, c, "bc"}, {c, a, "ca"}, {c, d, "cd"}} {
			_, err := bolttable.DefineCascadePrefix(e.from, e.to, e.name, prefix, o)
			mustCascade(t, err)
		}
		err := s.Seal()
		wantMisuse(t, "Seal", err, `"ab"`, `"bc"`, `"ca"`)
		if strings.Contains(err.Error(), `"cd"`) {
			t.Errorf("%v names cd, which is on no cycle", err)
		}
		if sealRefusalOpen != nil {
			sealRefusalOpen(t, s)
		}
	})
	t.Run("a cascade into its own table", func(t *testing.T) {
		s := mustSchema(t, "app")
		ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
		a := mustTable(t, ns, 1, "a", bolttable.TableOptions{ID: "app.work.a"})
		_, err := bolttable.DefineCascadePrefix(a, a, "self", prefix, o)
		mustCascade(t, err)
		wantMisuse(t, "Seal", s.Seal(), `"self"`, `"app.work.a"`)
	})
	t.Run("a diamond of cascades seals", func(t *testing.T) {
		s := mustSchema(t, "app")
		ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
		a := mustTable(t, ns, 1, "a", bolttable.TableOptions{ID: "app.work.a"})
		b := mustTable(t, ns, 2, "b", bolttable.TableOptions{ID: "app.work.b"})
		c := mustTable(t, ns, 3, "c", bolttable.TableOptions{ID: "app.work.c"})
		for _, e := range []struct {
			from, to *bolttable.Table[uint64, row]
			name     string
		}{{a, b, "ab"}, {a, c, "ac"}, {b, c, "bc"}} {
			_, err := bolttable.DefineCascadePrefix(e.from, e.to, e.name, prefix, o)
			mustCascade(t, err)
		}
		if err := s.Seal(); err != nil {
			t.Errorf("Seal: %v", err)
		}
	})
	t.Run("a group across two clearable namespaces seals", func(t *testing.T) {
		s := mustSchema(t, "app")
		a := mustNamespace(t, s, "a", bolttable.NamespaceOptions{ID: "app.a", Clearable: true})
		b := mustNamespace(t, s, "b", bolttable.NamespaceOptions{ID: "app.b", Clearable: true})
		mustTable(t, a, 1, "x", bolttable.TableOptions{ID: "app.a.x", ClearGroup: "app.g"})
		mustTable(t, b, 2, "y", bolttable.TableOptions{ID: "app.b.y", ClearGroup: "app.g"})
		if err := s.Seal(); err != nil {
			t.Errorf("Seal: %v", err)
		}
	})
}

// sealedStoredArms are TestSealedIsStored's arms over a file, appended
// from the platform's test files.
var sealedStoredArms = map[string]func(*testing.T){}

func TestSealedIsStored(t *testing.T) {
	s, _ := sealSchema(t)
	for _, info := range s.Tables() {
		if want := info.ID == "app.cache.secrets"; info.Sealed != want {
			t.Errorf("%s: Sealed = %v, want %v", info.ID, info.Sealed, want)
		}
	}
	for name, arm := range sealedStoredArms {
		t.Run(name, arm)
	}
}
