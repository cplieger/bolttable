package bolttable_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// deliveryKey is the context key whose value each delivery log entry
// records from its callback's context.
type deliveryKey struct{}

// deliveries records each change OnCommit received and each AfterCommit
// call registered through after, in the order they ran.
type deliveries struct {
	mu      sync.Mutex
	events  []string
	changes []bolttable.Change
}

func (d *deliveries) onCommit(ctx context.Context, c bolttable.Change) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kind := "app"
	if c.Reserved != nil {
		kind = map[bolttable.ReservedKind]string{bolttable.ReservedMark: "mark", bolttable.ReservedGap: "gap"}[c.Reserved.Kind]
	}
	d.events = append(d.events, fmt.Sprintf("%s %d %v", kind, c.Rev, ctx.Value(deliveryKey{})))
	d.changes = append(d.changes, c)
}

func (d *deliveries) after(ctx context.Context) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.events = append(d.events, fmt.Sprintf("after %v", ctx.Value(deliveryKey{})))
}

func (d *deliveries) log() ([]string, []bolttable.Change) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.events), slices.Clone(d.changes)
}

// wantMark fails the test unless c is a reserved mark at rev carrying
// epoch and no subjects or marks.
func wantMark(t *testing.T, c bolttable.Change, rev uint64, epoch [16]byte) {
	t.Helper()
	if c.Reserved == nil || c.Reserved.Kind != bolttable.ReservedMark || c.Reserved.Through != 0 || c.Rev != rev {
		t.Errorf("change %+v (Reserved %+v), want a ReservedMark at %d", c, c.Reserved, rev)
	}
	if len(c.Subjects) != 0 || len(c.Marks) != 0 {
		t.Errorf("the mark at %d carries subjects %v and marks %v, want none", c.Rev, c.Subjects, c.Marks)
	}
	if c.Epoch != epoch {
		t.Errorf("the mark at %d carries epoch %x, want %x", c.Rev, c.Epoch, epoch)
	}
}

func TestRunTimeMarksAreDelivered(t *testing.T) {
	var d deliveries
	db, tables, _ := newTxClearStore(t, bolttable.Options{OnCommit: d.onCommit})
	w := tables["app.w"]
	head0, _, _ := logState(t, db)
	write := func(what string, fn func(tx *bolttable.Tx) error) {
		t.Helper()
		ctx := context.WithValue(t.Context(), deliveryKey{}, what)
		if err := db.Update(ctx, func(tx *bolttable.Tx) error {
			if err := fn(tx); err != nil {
				return err
			}
			return tx.AfterCommit(d.after)
		}); err != nil {
			t.Fatalf("the %s Update: %v", what, err)
		}
	}
	clearing := func(then func(tx *bolttable.Tx) error) func(tx *bolttable.Tx) error {
		return func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(tables["app.t"]); err != nil {
				return err
			}
			if err := ackAll(tx); err != nil {
				return err
			}
			return then(tx)
		}
	}
	write("first", func(tx *bolttable.Tx) error { return w.Put(tx, 5, &row{N: 5}) })
	write("clear", clearing(func(*bolttable.Tx) error { return nil }))
	write("second", func(tx *bolttable.Tx) error { return w.Put(tx, 6, &row{N: 6}) })
	write("clear and write", clearing(func(tx *bolttable.Tx) error { return w.Put(tx, 7, &row{N: 7}) }))
	events, got := d.log()
	want := []string{
		fmt.Sprintf("app %d first", head0+1), "after first",
		fmt.Sprintf("mark %d clear", head0+2), "after clear",
		fmt.Sprintf("app %d second", head0+3), "after second",
		fmt.Sprintf("mark %d clear and write", head0+4), fmt.Sprintf("app %d clear and write", head0+5), "after clear and write",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("the deliveries ran as %q, want %q", events, want)
	}
	wantMark(t, got[1], head0+2, db.Epoch())
	wantMark(t, got[3], head0+4, db.Epoch())
	if c := got[4]; c.Reserved != nil || len(c.Subjects) != 1 || c.Epoch != db.Epoch() {
		t.Errorf("the clearing run's app change = %+v, want one subject and the open's epoch", c)
	}
}

func TestOpenTimeMarksAreNotDelivered(t *testing.T) {
	path := createContract(t, clearable())
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	db, _ := openUnder(t, path, clearable())
	head0, _, _ := logState(t, db)
	closeDB(t, db)
	var seen changes
	s, all := revised(revised(clearable(), "app.t", "b"), "app.u", "b").declare(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", OnCommit: seen.onCommit})
	if err != nil {
		t.Fatalf("the clearing open: %v", err)
	}
	closeAtEnd(t, db)
	head, lastMark, _ := logState(t, db)
	if head != head0+1 || lastMark != head {
		t.Fatalf("the clearing open left head (%d, %d), want its mark at %d", head, lastMark, head0+1)
	}
	users := all["app.t"].(*bolttable.Table[uint64, row])
	if err := db.Update(t.Context(), putRow(users, 2, 2)); err != nil {
		t.Fatal(err)
	}
	if got := seen.all(); len(got) != 1 || got[0].Reserved != nil || got[0].Rev != head+1 {
		t.Errorf("OnCommit received %+v, want only the app commit at %d", got, head+1)
	}
}

// unknownClear opens a Live over txClearContract whose next commit, an
// Update that calls Tx.Clear and writes a row, answers ErrCommitUnknown.
// It answers the Live, the schema, a copy of the file taken before that
// commit, the head before it, the Live's epoch and what OnCommit received.
func unknownClear(t *testing.T) (l *bolttable.Live, s *bolttable.Schema, image string, head0 uint64, epoch [16]byte, got []bolttable.Change) {
	t.Helper()
	h := &clearHooks{}
	c := txClearContract(h)
	s, tables := declareRows(t, c)
	path := createContract(t, c)
	for _, d := range c.tables {
		putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`})
	}
	var f metaFault
	var seen changes
	o := bolttabletest.WithFaults(bolttable.Options{Name: "app", OnCommit: seen.onCommit}, f.faults())
	l = newLive(t, path, s, o)
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := returns(t, "the View", func() error {
		return l.View(t.Context(), func(r *bolttable.ReadTx) error {
			var err error
			head0, err = r.Rev()
			return err
		})
	}); err != nil {
		t.Fatal(err)
	}
	image = filepath.Join(t.TempDir(), "x.db")
	if err := os.WriteFile(image, fileBytes(t, path), 0o600); err != nil {
		t.Fatal(err)
	}
	epoch = l.Epoch()
	f.armed.Store(true)
	err := returns(t, "the Update", func() error {
		return l.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(tables["app.t"]); err != nil {
				return err
			}
			if err := ackAll(tx); err != nil {
				return err
			}
			return tables["app.k1"].Put(tx, 1, &row{N: 2})
		})
	})
	f.armed.Store(false)
	wantUnknown(t, "the clearing commit", err)
	return l, s, image, head0, epoch, seen.all()
}

func TestUnknownClearIsAGap(t *testing.T) {
	wantGap := func(t *testing.T, got []bolttable.Change, head0 uint64, epoch [16]byte) {
		t.Helper()
		if len(got) != 1 {
			t.Fatalf("OnCommit received %+v, want one gap change", got)
		}
		c := got[0]
		if c.Reserved == nil || c.Reserved.Kind != bolttable.ReservedGap || c.Rev != head0+1 || c.Reserved.Through != head0+2 {
			t.Errorf("the delivered change = %+v (Reserved %+v), want ReservedGap from %d through %d", c, c.Reserved, head0+1, head0+2)
		}
		if len(c.Subjects) != 0 || len(c.Marks) != 0 || c.Epoch != epoch {
			t.Errorf("the gap change = %+v, want no subjects or marks and the Live's epoch %x", c, epoch)
		}
	}
	t.Run("the commit reached the disk", func(t *testing.T) {
		l, _, _, head0, epoch, got := unknownClear(t)
		wantGap(t, got, head0, epoch)
		if err := l.Reopen(closeContext(t)); err != nil {
			t.Fatalf("Live.Reopen: %v", err)
		}
		if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
			head, lastMark, _, err := bolttable.LogRevisions(r)
			if err != nil {
				return err
			}
			if head != head0+2 || lastMark != head0+1 {
				t.Errorf("the reopened head is (%d, %d), want (%d, %d) holding the recovered mark", head, lastMark, head0+2, head0+1)
			}
			p, err := r.Since(head0, 10)
			wantFull(t, "Since from before the gap after the reopen", p)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("the commit was lost", func(t *testing.T) {
		_, s, image, head0, epoch, got := unknownClear(t)
		wantGap(t, got, head0, epoch)
		db, err := bolttable.Open(t.Context(), image, s, bolttable.Options{Name: "app"})
		if err != nil {
			t.Fatalf("Open of the image before the commit: %v", err)
		}
		closeAtEnd(t, db)
		view(t, db, func(r *bolttable.ReadTx) {
			if rev, err := r.Rev(); err != nil || rev != head0 {
				t.Errorf("the image's head = %d, %v; want %d", rev, err, head0)
			}
		})
		wantPage(t, "Since from before the gap in the image", since(t, db, head0, 10), []uint64{}, false)
	})
}

// testClearMarkEpoch is TestChangeCarriesOpenEpoch's Tx.Clear arm: an
// admitted Tx.Clear's mark carries Live.Epoch.
func testClearMarkEpoch(t *testing.T) {
	h := &clearHooks{}
	c := txClearContract(h)
	s, tables := declareRows(t, c)
	path := createContract(t, c)
	for _, d := range c.tables {
		putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`})
	}
	var seen changes
	l := newLive(t, path, s, bolttable.Options{Name: "app", OnCommit: seen.onCommit})
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	var head0 uint64
	if err := returns(t, "the View", func() error {
		return l.View(t.Context(), func(r *bolttable.ReadTx) error {
			var err error
			head0, err = r.Rev()
			return err
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := returns(t, "the Update", func() error {
		return l.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(tables["app.t"]); err != nil {
				return err
			}
			return ackAll(tx)
		})
	}); err != nil {
		t.Fatalf("the clearing Update: %v", err)
	}
	got := seen.all()
	if len(got) != 1 {
		t.Fatalf("OnCommit received %+v, want the clear's mark", got)
	}
	wantMark(t, got[0], head0+1, l.Epoch())
}
