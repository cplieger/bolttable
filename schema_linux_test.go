package bolttable_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

type poisonFixture struct {
	s            *bolttable.Schema
	ns           *bolttable.Namespace
	tasks, jobs  *bolttable.Table[uint64, row]
	blobs, plain *bolttable.Table[uint64, bolttable.Blob]
	byN          *bolttable.Index[uint64, row]
}

func newPoisonFixture(t *testing.T) poisonFixture {
	t.Helper()
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"})
	f := poisonFixture{s: s, ns: ns, tasks: mustTable(t, ns, 1, "tasks", bolttable.TableOptions{ID: "app.work.tasks"}), jobs: mustTable(t, ns, 2, "jobs", bolttable.TableOptions{ID: "app.work.jobs"})}
	blobs, err := bolttable.Blobs(bolttable.BlobOptions{Layout: "test.payload"})
	if err != nil {
		t.Fatal(err)
	}
	if f.blobs, err = bolttable.DefineTable(ns, 3, "files", bolttable.Uint64Key{}, blobs, bolttable.TableOptions{ID: "app.work.files"}); err != nil {
		t.Fatal(err)
	}
	if f.plain, err = bolttable.DefineTable(ns, 4, "plain", bolttable.Uint64Key{}, bolttable.JSON[bolttable.Blob](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.work.plain"}); err != nil {
		t.Fatal(err)
	}
	f.byN = defineIndex(t, f.jobs, "by_n", false, func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil })
	return f
}

// laters makes one valid declaration of every kind on f.
func (f poisonFixture) laters() []struct {
	name    string
	declare func() error
} {
	entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
	weight := func(uint64, *row) (int64, error) { return 1, nil }
	prefix := func(k uint64) []byte { return u64(k) }
	o := bolttable.CascadeOptions[uint64, uint64, row]{Revision: "1"}
	return []struct {
		name    string
		declare func() error
	}{
		{"Namespace", func() error {
			_, err := f.s.Namespace("later", bolttable.NamespaceOptions{ID: "app.later"})
			return err
		}},
		{"DefineTable", func() error {
			_, err := bolttable.DefineTable(f.ns, 9, "later", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work.later"})
			return err
		}},
		{"DefineIndex", func() error {
			_, err := bolttable.DefineIndex(f.tasks, "later", bolttable.IndexOptions{Revision: "1"}, entries)
			return err
		}},
		{"DefineCounter", func() error {
			_, err := bolttable.DefineCounter(f.tasks, "later", bolttable.CounterOptions{Revision: "1"}, weight)
			return err
		}},
		{"DefineIndexOnHeader", func() error {
			_, err := bolttable.DefineIndexOnHeader(f.blobs, "later", bolttable.IndexOptions{Revision: "1"}, func(uint64, bolttable.BlobHeader) ([]bolttable.Entry, error) { return nil, nil })
			return err
		}},
		{"DefineCounterOnHeader", func() error {
			_, err := bolttable.DefineCounterOnHeader(f.blobs, "later", bolttable.CounterOptions{Revision: "1"}, func(uint64, bolttable.BlobHeader) (int64, error) { return 1, nil })
			return err
		}},
		{"DefineCascadePrefix", func() error { _, err := bolttable.DefineCascadePrefix(f.tasks, f.jobs, "later", prefix, o); return err }},
		{"DefineCascadeIndex", func() error {
			_, err := bolttable.DefineCascadeIndex(f.tasks, f.byN, "later_ix", prefix, o)
			return err
		}},
		{"Remove", func() error {
			return f.tasks.Remove(bolttable.Removal{Kind: bolttable.RemoveIndex, Name: "gone", Revision: "a"})
		}},
	}
}

// refusals makes one refused declaration of every kind on f.
func (f poisonFixture) refusals() []struct {
	name    string
	declare func() error
} {
	prefix := func(k uint64) []byte { return u64(k) }
	o := bolttable.CascadeOptions[uint64, uint64, row]{Revision: "1"}
	return []struct {
		name    string
		declare func() error
	}{
		{"a table ID taken", func() error {
			_, err := bolttable.DefineTable(f.ns, 8, "taken", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work"})
			return err
		}},
		{"a prefix taken", func() error {
			_, err := bolttable.DefineTable(f.ns, 1, "taken", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.work.taken"})
			return err
		}},
		{"a nil codec", func() error {
			_, err := bolttable.DefineTable[uint64, row](f.ns, 8, "taken", bolttable.Uint64Key{}, nil, bolttable.TableOptions{ID: "app.work.taken"})
			return err
		}},
		{"a namespace name outside the rules", func() error {
			_, err := f.s.Namespace("Taken", bolttable.NamespaceOptions{ID: "app.taken"})
			return err
		}},
		{"an index with no function", func() error {
			_, err := bolttable.DefineIndex[uint64, row](f.tasks, "taken", bolttable.IndexOptions{Revision: "1"}, nil)
			return err
		}},
		{"a counter with no function", func() error {
			_, err := bolttable.DefineCounter[uint64, row](f.tasks, "taken", bolttable.CounterOptions{Revision: "1"}, nil)
			return err
		}},
		{"a header index on a table Blobs does not encode", func() error {
			_, err := bolttable.DefineIndexOnHeader(f.plain, "taken", bolttable.IndexOptions{Revision: "1"}, func(uint64, bolttable.BlobHeader) ([]bolttable.Entry, error) { return nil, nil })
			return err
		}},
		{"a header counter on a table Blobs does not encode", func() error {
			_, err := bolttable.DefineCounterOnHeader(f.plain, "taken", bolttable.CounterOptions{Revision: "1"}, func(uint64, bolttable.BlobHeader) (int64, error) { return 1, nil })
			return err
		}},
		{"a cascade with no prefix", func() error {
			_, err := bolttable.DefineCascadePrefix(f.tasks, f.jobs, "taken", nil, o)
			return err
		}},
		{"a cascade with no child", func() error {
			_, err := bolttable.DefineCascadePrefix(f.tasks, (*bolttable.Table[uint64, row])(nil), "taken", prefix, o)
			return err
		}},
		{"a cascade through no index", func() error {
			_, err := bolttable.DefineCascadeIndex(f.tasks, (*bolttable.Index[uint64, row])(nil), "taken", prefix, o)
			return err
		}},
		{"a removal of no kind", func() error {
			return f.tasks.Remove(bolttable.Removal{Name: "taken", Revision: "a"})
		}},
	}
}

func TestRefusedDeclarationPoisonsSchema(t *testing.T) {
	t.Run("an unrefused schema takes every declaration", func(t *testing.T) {
		f := newPoisonFixture(t)
		for _, later := range f.laters() {
			if err := later.declare(); err != nil {
				t.Errorf("%s: %v", later.name, err)
			}
		}
		if err := f.s.Seal(); err != nil {
			t.Errorf("Seal: %v", err)
		}
	})
	t.Run("a declaration after the seal keeps nothing", func(t *testing.T) {
		f := newPoisonFixture(t)
		if err := f.s.Seal(); err != nil {
			t.Fatal(err)
		}
		first := f.refusals()[0].declare()
		wantMisuse(t, "a declaration after the seal", first, "sealed")
		for _, later := range f.laters() {
			if err := later.declare(); !errors.Is(err, bolttable.ErrMisuse) || errors.Is(err, first) {
				t.Errorf("%s after the seal: %v, want its own refusal", later.name, err)
			}
		}
	})
	for i, c := range newPoisonFixture(t).refusals() {
		t.Run(c.name, func(t *testing.T) {
			f := newPoisonFixture(t)
			refusals := f.refusals()
			refused := refusals[i].declare()
			wantMisuse(t, refusals[i].name, refused)
			for _, later := range append(f.laters(), refusals...) {
				if err := later.declare(); !errors.Is(err, refused) || err.Error() != refused.Error() {
					t.Errorf("%s after the refusal: %v, want the refusal %v", later.name, err, refused)
				}
			}
			if err := f.s.Seal(); !errors.Is(err, refused) {
				t.Errorf("Seal: %v, want the refusal %v", err, refused)
			}
			dir := t.TempDir()
			db, err := bolttable.Create(t.Context(), filepath.Join(dir, "x.db"), f.s, storeOptions(), nil)
			closeIfOpen(t, db)
			if !errors.Is(err, refused) {
				t.Errorf("Create: %v, want the refusal %v", err, refused)
			}
			entries, err := os.ReadDir(dir)
			if err != nil || len(entries) != 0 {
				t.Errorf("the refused Create left %v (%v)", entries, err)
			}
		})
	}
}
