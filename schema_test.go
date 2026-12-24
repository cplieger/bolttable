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

func rowCodec() bolttable.Codec[row] { return bolttable.JSON[row]() }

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

func mustTable(t *testing.T, ns *bolttable.Namespace, name string, o bolttable.TableOptions) *bolttable.Table[uint64, row] {
	t.Helper()
	tb, err := bolttable.DefineTable(ns, name, bolttable.Uint64Key{}, rowCodec(), o)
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
			mustTable(t, f.ns, "tasks", bolttable.TableOptions{ID: "app.work.tasks"})
			return f
		}
		for _, id := range append(slices.Clone(badIDs), "bolttable", "bolttable.x", "app", "apps.tasks", "other.tasks", "work.tasks") {
			_, err := bolttable.DefineTable(fresh(t).ns, "tasks", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: id})
			wantMisuse(t, "table ID "+id, err, `"`+id+`"`, `"tasks"`)
		}
		for _, name := range badIDs {
			_, err := bolttable.DefineTable(fresh(t).ns, name, bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.t"})
			wantMisuse(t, "table name "+name, err, `"`+name+`"`)
		}
		_, err := bolttable.DefineTable(withTasks(t).ns, "jobs", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work"})
		wantMisuse(t, "table ID equal to a namespace's", err, `"app.work"`, `"jobs"`)
		_, err = bolttable.DefineTable(withTasks(t).other, "jobs", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work.tasks"})
		wantMisuse(t, "duplicate table ID", err, `"app.work.tasks"`, `"jobs"`)
		_, err = withTasks(t).s.Namespace("third", bolttable.NamespaceOptions{ID: "app.work.tasks"})
		wantMisuse(t, "namespace ID equal to a table's", err, `"app.work.tasks"`, `"third"`)
		_, err = bolttable.DefineTable(withTasks(t).ns, "tasks", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work.jobs"})
		wantMisuse(t, "duplicate table name", err, `"tasks"`)
		f := withTasks(t)
		mustTable(t, f.other, "tasks", bolttable.TableOptions{ID: "app.other.tasks"})
		mustTable(t, f.ns, "a.b", bolttable.TableOptions{ID: "app.x_y-z"})
	})
	t.Run("index and counter", func(t *testing.T) {
		type fixture struct {
			s         *bolttable.Schema
			tb, other *bolttable.Table[uint64, row]
		}
		fresh := func(t *testing.T) fixture {
			s := mustSchema(t, "app")
			ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
			return fixture{s, mustTable(t, ns, "tasks", bolttable.TableOptions{ID: "app.work.tasks"}), mustTable(t, ns, "jobs", bolttable.TableOptions{ID: "app.work.jobs"})}
		}
		entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
		weight := func(uint64, *row) (int64, error) { return 1, nil }
		for kind, define := range map[string]func(tb *bolttable.Table[uint64, row], name string, nilFn bool) error{
			"index": func(tb *bolttable.Table[uint64, row], name string, nilFn bool) error {
				fn := entries
				if nilFn {
					fn = nil
				}
				_, err := bolttable.DefineIndex(tb, name, bolttable.IndexOptions{}, fn)
				return err
			},
			"counter": func(tb *bolttable.Table[uint64, row], name string, nilFn bool) error {
				fn := weight
				if nilFn {
					fn = nil
				}
				_, err := bolttable.DefineCounter(tb, name, bolttable.CounterOptions{}, fn)
				return err
			},
		} {
			for _, name := range badIDs {
				wantMisuse(t, kind+" name "+name, define(fresh(t).tb, name, false), `"`+name+`"`, `"app.work.tasks"`)
			}
			f := fresh(t)
			if err := errors.Join(define(f.tb, "x", false), define(f.other, "x", false)); err != nil {
				t.Errorf("one %s name in two tables: %v", kind, err)
			}
			wantMisuse(t, "duplicate "+kind+" name", define(f.tb, "x", false), `"x"`, `"app.work.tasks"`)
			wantMisuse(t, kind+" of a nil function", define(fresh(t).tb, "x", true), `"x"`, `"app.work.tasks"`)
			wantMisuse(t, kind+" of a nil table", define(nil, "x", false), `"x"`)
		}
		f := fresh(t)
		defineIndex(t, f.tb, "count", false, entries)
		defineCounter(t, f.tb, "count", weight)
	})
	t.Run("cascade", func(t *testing.T) {
		type fixture struct {
			s                   *bolttable.Schema
			tasks, steps, notes *bolttable.Table[uint64, row]
			byTask, uniqueIx    *bolttable.Index[uint64, row]
		}
		entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
		prefix := func(k uint64) []byte { return u64(k) }
		fresh := func(t *testing.T) fixture {
			s := mustSchema(t, "app")
			ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
			other := mustNamespace(t, s, "other", bolttable.NamespaceOptions{ID: "app.other"})
			f := fixture{s: s}
			f.tasks = mustTable(t, ns, "tasks", bolttable.TableOptions{ID: "app.work.tasks"})
			f.steps = mustTable(t, ns, "steps", bolttable.TableOptions{ID: "app.work.steps"})
			f.notes = mustTable(t, other, "notes", bolttable.TableOptions{ID: "app.other.notes"})
			f.byTask = defineIndex(t, f.steps, "by_task", false, entries)
			f.uniqueIx = defineIndex(t, f.steps, "by_slug", true, entries)
			return f
		}
		withSteps := func(t *testing.T) fixture {
			f := fresh(t)
			noErr(t, bolttable.DefineCascadePrefix(f.tasks, f.steps, "steps", prefix))
			return f
		}
		for _, name := range badIDs {
			f := fresh(t)
			err := bolttable.DefineCascadePrefix(f.tasks, f.steps, name, prefix)
			wantMisuse(t, "cascade name "+name, err, `"`+name+`"`, `"app.work.tasks"`)
		}
		f := withSteps(t)
		err := bolttable.DefineCascadeIndex(f.tasks, f.byTask, "steps", prefix)
		wantMisuse(t, "a cascade name taken in the parent's namespace", err, `"steps"`, `"app.work.tasks"`)
		f = withSteps(t)
		if err := bolttable.DefineCascadePrefix(f.notes, f.steps, "steps", prefix); err != nil {
			t.Errorf("a cascade name another namespace's cascade holds: %v", err)
		}
		f = fresh(t)
		err = bolttable.DefineCascadeIndex(f.tasks, f.uniqueIx, "unique", prefix)
		wantMisuse(t, "a unique via index", err, `"unique"`, "by_slug")
		t.Run("tables of two schemas poison only the parent's", func(t *testing.T) {
			parent := mustSchema(t, "app")
			foreign := mustTable(t, mustNamespace(t, parent, "work", bolttable.NamespaceOptions{ID: "app.work"}), "tasks", bolttable.TableOptions{ID: "app.work.tasks"})
			child := fresh(t)
			err := bolttable.DefineCascadePrefix(foreign, child.steps, "foreign", prefix)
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
	})
	t.Run("missing parts", func(t *testing.T) {
		fresh := func(t *testing.T) *bolttable.Namespace {
			return mustNamespace(t, mustSchema(t, "app"), "work", bolttable.NamespaceOptions{ID: "app.work"})
		}
		_, err := bolttable.DefineTable(nil, "tasks", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "nil namespace", err, `"tasks"`)
		_, err = bolttable.DefineTable[uint64, row](fresh(t), "tasks", nil, rowCodec(), bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "nil key codec", err, `"app.tasks"`)
		_, err = bolttable.DefineTable[uint64, row](fresh(t), "tasks", bolttable.Uint64Key{}, nil, bolttable.TableOptions{ID: "app.tasks"})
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
		_, err = bolttable.DefineTable(new(bolttable.Namespace), "tasks", bolttable.Uint64Key{}, rowCodec(),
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

func TestSealOnceAnswersTheFirstResult(t *testing.T) {
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
	users := mustTable(t, ns, "users", bolttable.TableOptions{ID: "app.kept.users"})
	noErr(t, bolttable.DefineCascadePrefix(users, users, "self", u64))
	first := s.Seal()
	wantMisuse(t, "first Seal", first, `"app.kept.users"`, `"self"`)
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

// keepRow is a step that leaves the row as it is.
func keepRow(k uint64, v *row) (uint64, *row, error) { return k, v, nil }

func TestSealRefusesBadGroupsAndCycles(t *testing.T) {
	prefix := func(k uint64) []byte { return u64(k) }
	t.Run("every refusal is named", func(t *testing.T) {
		s := mustSchema(t, "app")
		kept := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
		a := mustTable(t, kept, "a", bolttable.TableOptions{ID: "app.kept.a"})
		b := mustTable(t, kept, "b", bolttable.TableOptions{ID: "app.kept.b", Form: 3})
		noErr(t, bolttable.DefineCascadePrefix(a, a, "self", prefix))
		noErr(t, bolttable.DefineStep(b, 1, bolttable.Uint64Key{}, rowCodec(), keepRow))
		wantMisuse(t, "Seal", s.Seal(), `"app.kept.a"`, `"app.kept.b"`)
	})
	t.Run("cascade from a clearable table into a kept one", func(t *testing.T) {
		s := mustSchema(t, "app")
		kept := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
		cache := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.cache", Clearable: true})
		pages := mustTable(t, cache, "pages", bolttable.TableOptions{ID: "app.cache.pages"})
		users := mustTable(t, kept, "users", bolttable.TableOptions{ID: "app.kept.users"})
		feeds := mustTable(t, cache, "feeds", bolttable.TableOptions{ID: "app.cache.feeds"})
		noErr(t, bolttable.DefineCascadePrefix(pages, users, "owned", prefix))
		noErr(t, bolttable.DefineCascadePrefix(users, feeds, "cached", prefix))
		err := s.Seal()
		wantMisuse(t, "Seal", err, `"owned"`, `"app.cache.pages"`, `"app.kept.users"`)
		if strings.Contains(err.Error(), `"cached"`) {
			t.Errorf("%v names the kept-to-clearable cascade, which seals", err)
		}
		sealRefusalOpen(t, s)
	})
	t.Run("a cycle of three cascades", func(t *testing.T) {
		s := mustSchema(t, "app")
		ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
		a := mustTable(t, ns, "a", bolttable.TableOptions{ID: "app.work.a"})
		b := mustTable(t, ns, "b", bolttable.TableOptions{ID: "app.work.b"})
		c := mustTable(t, ns, "c", bolttable.TableOptions{ID: "app.work.c"})
		d := mustTable(t, ns, "d", bolttable.TableOptions{ID: "app.work.d"})
		for _, e := range []struct {
			from, to *bolttable.Table[uint64, row]
			name     string
		}{{a, b, "ab"}, {b, c, "bc"}, {c, a, "ca"}, {c, d, "cd"}} {
			noErr(t, bolttable.DefineCascadePrefix(e.from, e.to, e.name, prefix))
		}
		err := s.Seal()
		wantMisuse(t, "Seal", err, `"ab"`, `"bc"`, `"ca"`)
		if strings.Contains(err.Error(), `"cd"`) {
			t.Errorf("%v names cd, which is on no cycle", err)
		}
		sealRefusalOpen(t, s)
	})
	t.Run("a diamond of cascades seals", func(t *testing.T) {
		s := mustSchema(t, "app")
		ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
		a := mustTable(t, ns, "a", bolttable.TableOptions{ID: "app.work.a"})
		b := mustTable(t, ns, "b", bolttable.TableOptions{ID: "app.work.b"})
		c := mustTable(t, ns, "c", bolttable.TableOptions{ID: "app.work.c"})
		for _, e := range []struct {
			from, to *bolttable.Table[uint64, row]
			name     string
		}{{a, b, "ab"}, {a, c, "ac"}, {b, c, "bc"}} {
			noErr(t, bolttable.DefineCascadePrefix(e.from, e.to, e.name, prefix))
		}
		if err := s.Seal(); err != nil {
			t.Errorf("Seal: %v", err)
		}
	})
}
