package changefeed

import (
	"bytes"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2/feedwire"
)

// threadParents names the synthetic thread subject of a message row, read
// from the subject's key "<thread>/<message>" so a deleted row still has one.
func threadParents(messages *bolttable.Table[[]byte, row]) func(*bolttable.Tx, bolttable.Subject) ([]bolttable.Subject, error) {
	return func(_ *bolttable.Tx, s bolttable.Subject) ([]bolttable.Subject, error) {
		if s[0] != messages.Prefix() {
			return nil, nil
		}
		k, err := messages.Key(s)
		if err != nil {
			return nil, err
		}
		thread, _, _ := bytes.Cut(k, []byte("/"))
		return []bolttable.Subject{threadSubject(string(thread)), threadSubject(string(thread))}, nil
	}
}

func threadSubject(thread string) bolttable.Subject {
	return bolttable.Synthetic([]byte("thread:" + thread))
}

type changes struct {
	mu  sync.Mutex
	got []bolttable.Change
}

func (c *changes) add(ch bolttable.Change) {
	c.mu.Lock()
	c.got = append(c.got, ch)
	c.mu.Unlock()
}

func (c *changes) all() []bolttable.Change {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.got)
}

func openParents(t *testing.T, parents func(*bolttable.Tx, bolttable.Subject) ([]bolttable.Subject, error)) (*bolttable.DB, *bolttable.Table[[]byte, row], *changes) {
	t.Helper()
	s := bolttable.NewSchema("s")
	messages := declare(t, namespace(t, s), 0x01, "messages", false)
	if parents == nil {
		parents = threadParents(messages)
	}
	got := &changes{}
	db, err := bolttable.Open(filepath.Join(t.TempDir(), "s.bolt"), s, bolttable.Options{
		Retention:    100,
		BeforeCommit: WithParents(parents),
		OnCommit:     got.add,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, messages, got
}

func put(tx *bolttable.Tx, tb *bolttable.Table[[]byte, row], keys ...string) error {
	for _, k := range keys {
		if err := tb.Put(tx, []byte(k), &row{Name: k}); err != nil {
			return err
		}
	}
	return nil
}

func subjectsEqual(a, b []bolttable.Subject) bool {
	return slices.EqualFunc(a, b, func(x, y bolttable.Subject) bool { return bytes.Equal(x, y) })
}

func TestWithParentsKeepsTouched(t *testing.T) {
	db, messages, got := openParents(t, nil)
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		tx.Touch(threadSubject("b"))
		return put(tx, messages, "a/1", "b/1", "a/2")
	})
	if err != nil {
		t.Fatal(err)
	}
	all := got.all()
	if len(all) != 1 {
		t.Fatalf("OnCommit received %d changes, want 1", len(all))
	}
	want := []bolttable.Subject{
		threadSubject("b"),
		messages.Subject([]byte("a/1")), messages.Subject([]byte("b/1")), messages.Subject([]byte("a/2")),
		threadSubject("a"),
	}
	if !subjectsEqual(all[0].Subjects, want) {
		t.Errorf("Change.Subjects = %q, want %q", all[0].Subjects, want)
	}
}

func TestWithParentsError(t *testing.T) {
	errLookup := errors.New("parent lookup failed")
	db, messages, got := openParents(t, func(_ *bolttable.Tx, s bolttable.Subject) ([]bolttable.Subject, error) {
		if bytes.HasSuffix(s, []byte("/2")) {
			return nil, errLookup
		}
		return []bolttable.Subject{threadSubject("a")}, nil
	})
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, messages, "a/1", "a/2") })
	if !errors.Is(err, errLookup) {
		t.Fatalf("Update() = %v, want an error matching %v", err, errLookup)
	}
	if n := len(got.all()); n != 0 {
		t.Errorf("OnCommit received %d changes, want 0", n)
	}
	err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
		rev, err := r.Rev()
		if err != nil {
			return err
		}
		if rev != 0 {
			t.Errorf("Rev() = %d, want 0", rev)
		}
		_, found, err := messages.Get(r, []byte("a/1"))
		if found {
			t.Error(`Get("a/1") found the row of a failed transaction`)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestWithParentsNilPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("WithParents(nil) did not panic")
		}
	}()
	WithParents(nil)
}

func TestWithParentsDeletedChild(t *testing.T) {
	db, messages, got := openParents(t, nil)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, messages, "a/1") }); err != nil {
		t.Fatal(err)
	}
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		_, err := messages.Delete(tx, []byte("a/1"))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	all := got.all()
	if len(all) != 2 {
		t.Fatalf("OnCommit received %d changes, want 2", len(all))
	}
	want := []bolttable.Subject{messages.Subject([]byte("a/1")), threadSubject("a")}
	if !subjectsEqual(all[1].Subjects, want) {
		t.Errorf("deletion's Change.Subjects = %q, want %q", all[1].Subjects, want)
	}
}

func TestChildPutWithParentGivesBothKinds(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	read := fx.connect(t, viewRead, "")
	epoch := fx.epoch(t, viewRead, "store")

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.messages, "t1/m1") })
	wantChanged(t, read, feedwire.Changed{Source: "store", Epoch: epoch, Rev: 1, Kinds: []string{"messages", "threads"}})
	a := fx.catchUp(t, viewRead, "store", 0)
	wantPartial(t, &a, 1)
	if got := rowNames(&a, "messages"); !slices.Equal(got, []string{"t1/m1"}) || len(a.removed) != 0 {
		t.Errorf("put's catch-up upserts %v removed %v, want messages [t1/m1] and no removal", got, a.removed)
	}
	if !slices.Equal(a.signals, []string{"threads"}) {
		t.Errorf("put's catch-up signals %v, want [threads]", a.signals)
	}

	update(t, fx.store, func(tx *bolttable.Tx) error { return del(tx, fx.messages, "t1/m1") })
	wantChanged(t, read, feedwire.Changed{Source: "store", Epoch: epoch, Rev: 2, Kinds: []string{"messages", "threads"}})
	a = fx.catchUp(t, viewRead, "store", 1)
	wantPartial(t, &a, 2)
	if len(a.upserts) != 0 || !slices.Equal(a.removed["messages"], []string{"t1/m1"}) {
		t.Errorf("deletion's catch-up upserts %v removed %v, want no upsert and messages [t1/m1] removed", a.upserts, a.removed)
	}
	if !slices.Equal(a.signals, []string{"threads"}) {
		t.Errorf("deletion's catch-up signals %v, want [threads]", a.signals)
	}
}
