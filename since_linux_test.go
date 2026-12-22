package bolttable_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// commitRows puts keys 1 to n into users, one Update each, so the log
// holds revisions 1 to n.
func commitRows(t *testing.T, db *bolttable.DB, users *bolttable.Table[uint64, row], n uint64) {
	t.Helper()
	for k := uint64(1); k <= n; k++ {
		if err := db.Update(t.Context(), putRow(users, k, int(k))); err != nil {
			t.Fatal(err)
		}
	}
}

// openSchema opens path under s with the tests' store options, closed when
// the test ends.
func openSchema(t *testing.T, path string, s *bolttable.Schema) *bolttable.DB {
	t.Helper()
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	closeAtEnd(t, wantStore(t, db, err))
	return db
}

// handEdit runs fn in one Update, for edits of the library bucket by hand.
func handEdit(t *testing.T, db *bolttable.DB, fn func(tx *bolttable.Tx) error) {
	t.Helper()
	if err := db.Update(t.Context(), fn); err != nil {
		t.Fatal(err)
	}
}

// deleteEntries deletes the log entries at revs by hand.
func deleteEntries(t *testing.T, db *bolttable.DB, revs ...uint64) {
	t.Helper()
	handEdit(t, db, func(tx *bolttable.Tx) error {
		for _, r := range revs {
			if err := bolttable.DeleteLogEntry(tx, r); err != nil {
				return err
			}
		}
		return nil
	})
}

// since answers db's Since(after, limit) in one View.
func since(t *testing.T, db *bolttable.DB, after uint64, limit int) bolttable.ChangePage {
	t.Helper()
	var p bolttable.ChangePage
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if p, err = r.Since(after, limit); err != nil {
			t.Fatalf("Since(%d, %d) = %v", after, limit, err)
		}
	})
	return p
}

// pageRevs answers a page's revisions.
func pageRevs(p bolttable.ChangePage) []uint64 {
	revs := []uint64{}
	for _, c := range p.Changes {
		revs = append(revs, c.Rev)
	}
	return revs
}

// wantFull fails the test unless p is a Full answer.
func wantFull(t *testing.T, what string, p bolttable.ChangePage) {
	t.Helper()
	if !p.Full || p.Changes != nil || p.More {
		t.Errorf("%s = %+v, want Full with nil Changes and no More", what, p)
	}
}

// wantPage fails the test unless p holds exactly revs and more.
func wantPage(t *testing.T, what string, p bolttable.ChangePage, revs []uint64, more bool) {
	t.Helper()
	if p.Full || p.Changes == nil || !slices.Equal(pageRevs(p), revs) || p.More != more {
		t.Errorf("%s = %+v (revisions %v), want revisions %v, More %v, not Full", what, p, pageRevs(p), revs, more)
	}
}

func TestSinceRange(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	commitRows(t, db, users, 3)
	wantFull(t, "Since(4) at head 3", since(t, db, 4, 10))
	wantPage(t, "Since(3) at head 3", since(t, db, 3, 10), []uint64{}, false)
	wantPage(t, "Since(0, 2)", since(t, db, 0, 2), []uint64{1, 2}, true)
	p := since(t, db, 2, 2)
	wantPage(t, "Since(2, 2)", p, []uint64{3}, false)
	if len(p.Changes) != 1 {
		t.Fatal("no revision 3 to check")
	}
	if c := p.Changes[0]; c.Reserved != nil || len(c.Subjects) != 1 || len(c.Marks) != 0 {
		t.Errorf("revision 3 = %+v, want an app commit with one subject", c)
	} else if k, err := users.Key(c.Subjects[0]); err != nil || k != 3 {
		t.Errorf("revision 3's subject names key %d (%v), want 3", k, err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		for _, limit := range []int{0, -1} {
			if _, err := r.Since(0, limit); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("Since(0, %d) = %v, want ErrMisuse", limit, err)
			}
		}
	})

	deleteEntries(t, db, 1, 2)
	wantFull(t, "Since(0) over a log starting at 3", since(t, db, 0, 10))
	wantFull(t, "Since(1) over a log starting at 3", since(t, db, 1, 10))
	wantPage(t, "Since(2) over a log starting at 3", since(t, db, 2, 10), []uint64{3}, false)

	deleteEntries(t, db, 3)
	wantPage(t, "Since(3) over a log emptied through the head", since(t, db, 3, 10), []uint64{}, false)
	wantFull(t, "Since(2) over a log emptied through the head", since(t, db, 2, 10))

	var done *bolttable.ReadTx
	view(t, db, func(r *bolttable.ReadTx) { done = r })
	if _, err := done.Since(0, 10); !errors.Is(err, bolttable.ErrTxDone) {
		t.Errorf("Since after the transaction ended = %v, want ErrTxDone", err)
	}

	handEdit(t, db, func(tx *bolttable.Tx) error { return bolttable.SetHeadBytes(tx, make([]byte, 15)) })
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, err := r.Since(0, 10)
		return err
	}); !isCorruptRecord(err, bolttable.LibraryHead) {
		t.Errorf("Since over a 15-byte head = %v, want the head record's CorruptRecord", err)
	}
}

// isCorruptRecord reports whether err is the *CorruptError CorruptRecord
// of the library record rec.
func isCorruptRecord(err error, rec bolttable.LibraryRecord) bool {
	var ce *bolttable.CorruptError
	return errors.As(err, &ce) && ce.What == bolttable.CorruptRecord && ce.Namespace == "bolttable" && ce.Table == "" && ce.Record == rec
}

// isCorrupt reports whether err is a *CorruptError of what.
func isCorrupt(err error, what bolttable.CorruptWhat) bool {
	var ce *bolttable.CorruptError
	return errors.As(err, &ce) && ce.What == what
}

func TestSinceReturnsCopies(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := tx.Mark("mk"); err != nil {
			return err
		}
		return users.Put(tx, 1, &row{N: 1})
	}); err != nil {
		t.Fatal(err)
	}
	page := since(t, db, 0, 10)
	if len(page.Changes) != 1 || len(page.Changes[0].Subjects) != 1 || len(page.Changes[0].Marks) != 1 {
		t.Fatalf("Since(0) = %+v, want one change with one subject and one mark", page)
	}
	first := page.Changes[0]
	first.Subjects[0][len(first.Subjects[0])-1] ^= 0xff
	first.Marks[0] = "changed"
	again := since(t, db, 0, 10).Changes[0]
	if k, err := users.Key(again.Subjects[0]); err != nil || k != 1 || again.Marks[0] != "mk" {
		t.Errorf("a second read answers key %d (%v) and marks %q after the first page was changed, want key 1 and mark mk", k, err, again.Marks)
	}
}

func TestSinceRefusesAHoleInsideAPage(t *testing.T) {
	rec, logger := newRecorder()
	o := storeOptions()
	o.Logger = logger
	db, users := callbackStore(t, o)
	commitRows(t, db, users, 9)
	deleteEntries(t, db, 1, 2, 3, 4, 7)
	wantFull(t, "Since(4, 10) over a hole at 7", since(t, db, 4, 10))
	wantPage(t, "Since(4, 2), which ends before the hole", since(t, db, 4, 2), []uint64{5, 6}, true)
	wantFull(t, "Since(6, 2), the continuation that meets the hole", since(t, db, 6, 2))
	wantPage(t, "Since(7, 10), past the hole", since(t, db, 7, 10), []uint64{8, 9}, false)
	var damaged []string
	for _, r := range rec.all() {
		if r.Message == "bolttable.changelog.damaged" {
			damaged = append(damaged, attrs(r)["rev"].String())
		}
	}
	if !slices.Equal(damaged, []string{"7"}) {
		t.Errorf("damage lines name %q, want one line naming revision 7", damaged)
	}
}

func TestDamagedEntryAnswersFull(t *testing.T) {
	for _, c := range []struct {
		name  string
		entry []byte
	}{
		{"an entry whose bytes do not split", []byte{0, 5}},
		{"an entry with bytes left over", []byte{0, 0, 0, 7}},
		{"a kind-1 entry above the head's lastmark", []byte{1}},
		{"an entry of an unknown kind", []byte{2}},
		{"an empty entry", []byte{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, users := callbackStore(t, storeOptions())
			commitRows(t, db, users, 5)
			handEdit(t, db, func(tx *bolttable.Tx) error { return bolttable.PutLogEntry(tx, 3, c.entry) })
			wantFull(t, "Since(2) over the damaged entry 3", since(t, db, 2, 10))
			wantPage(t, "Since(3), past the damaged entry", since(t, db, 3, 10), []uint64{4, 5}, false)
			wantPage(t, "Since(0, 2), before the damaged entry", since(t, db, 0, 2), []uint64{1, 2}, true)
		})
	}
}

// putW commits row k of app.w in its own Update.
func putW(t *testing.T, db *bolttable.DB, tables map[string]*bolttable.Table[uint64, row], k uint64) {
	t.Helper()
	if err := db.Update(t.Context(), putRow(tables["app.w"], k, int(k))); err != nil {
		t.Fatal(err)
	}
}

func TestSinceAcrossMarks(t *testing.T) {
	db, tables, _ := newTxClearStore(t, bolttable.Options{})
	head0, _, _ := logState(t, db)
	for k := uint64(5); k <= 7; k++ {
		putW(t, db, tables, k)
	}
	if err := clearIn(t, db, tables["app.t"], func(tx *bolttable.Tx) error {
		if err := ackAll(tx); err != nil {
			return err
		}
		return tables["app.w"].Put(tx, 8, &row{N: 8})
	}); err != nil {
		t.Fatalf("the clearing Update: %v", err)
	}
	putW(t, db, tables, 9)
	mark := head0 + 4
	if head, lastMark, _ := logState(t, db); head != head0+6 || lastMark != mark {
		t.Fatalf("the log's head is (%d, %d), want (%d, %d)", head, lastMark, head0+6, mark)
	}
	wantFull(t, "Since from before the clear", since(t, db, head0, 10))
	wantFull(t, "Since from before the clear, the clear beyond the first page", since(t, db, head0, 2))
	wantFull(t, "Since from the revision below the mark", since(t, db, mark-1, 10))
	wantPage(t, "Since from the mark", since(t, db, mark, 10), []uint64{mark + 1, mark + 2}, false)
	wantPage(t, "Since from the mark, one per page", since(t, db, mark, 1), []uint64{mark + 1}, true)
}

func TestSincePagesAgreeInOneTransaction(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	commitRows(t, db, users, 1)
	var firstRev, secondRev uint64
	read := func(at *uint64) {
		view(t, db, func(r *bolttable.ReadTx) {
			rev, err := r.Rev()
			if err != nil {
				t.Fatal(err)
			}
			*at = rev
			if _, _, err := users.Get(r, 1); err != nil {
				t.Fatal(err)
			}
		})
	}
	read(&firstRev)
	if err := db.Update(t.Context(), putRow(users, 1, 2)); err != nil {
		t.Fatal(err)
	}
	read(&secondRev)
	wantPage(t, "Since from the first View's Rev", since(t, db, firstRev, 10), []uint64{2}, false)
	wantPage(t, "Since from the second View's Rev", since(t, db, secondRev, 10), []uint64{}, false)
	t.Run("a concurrent Tx.Clear", testPagesAcrossClear)
}

// testPagesAcrossClear is TestSincePagesAgreeInOneTransaction's clear arm:
// a Tx.Clear committed between two pages leaves one View's pages on the
// pre-clear log and turns a later View's page Full.
func testPagesAcrossClear(t *testing.T) {
	db, tables, _ := newTxClearStore(t, bolttable.Options{})
	head0, _, _ := logState(t, db)
	for k := uint64(5); k <= 8; k++ {
		putW(t, db, tables, k)
	}
	clearNow := func() {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- clearIn(t, db, tables["app.t"], ackAll) }()
		if err := await(t, done, "the clearing Update's answer"); err != nil {
			t.Fatalf("the clearing Update: %v", err)
		}
	}
	view(t, db, func(r *bolttable.ReadTx) {
		page := func(after uint64) bolttable.ChangePage {
			p, err := r.Since(after, 2)
			if err != nil {
				t.Fatalf("Since(%d, 2) = %v", after, err)
			}
			return p
		}
		wantPage(t, "the first page", page(head0), []uint64{head0 + 1, head0 + 2}, true)
		clearNow()
		wantPage(t, "the second page, read after the clear in the same View", page(head0+2), []uint64{head0 + 3, head0 + 4}, false)
	})
	mark := head0 + 5
	if head, lastMark, _ := logState(t, db); head != mark || lastMark != mark {
		t.Fatalf("the log's head after the clear is (%d, %d), want the mark's (%d, %d)", head, lastMark, mark, mark)
	}
	putW(t, db, tables, 9)
	putW(t, db, tables, 10)
	wantPage(t, "the first page in its own View", since(t, db, mark, 1), []uint64{mark + 1}, true)
	clearNow()
	wantFull(t, "the next page in a View after the clear", since(t, db, mark+1, 1))
}

func TestEpochPerOpen(t *testing.T) {
	path, s, users := liveStore(t)
	db := openSchema(t, path, s)
	commitRows(t, db, users, 1)
	first := db.Epoch()
	db = reopen(t, db, path, s, storeOptions())
	second := db.Epoch()
	closeDB(t, db)
	ro, err := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{})
	closeAtEnd(t, wantStore(t, ro, err))
	third := ro.Epoch()
	if err := ro.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	var zero [16]byte
	if first == zero || first == second || third == first || third == second {
		t.Errorf("epochs %x, %x and the read-only open's %x, want three different nonzero values", first, second, third)
	}
	t.Run("a Tx.Clear keeps it", func(t *testing.T) {
		db, tables, _ := newTxClearStore(t, bolttable.Options{})
		before := db.Epoch()
		if err := clearIn(t, db, tables["app.t"], ackAll); err != nil {
			t.Fatalf("the clearing Update: %v", err)
		}
		if after := db.Epoch(); after != before {
			t.Errorf("the epoch after a Tx.Clear is %x, want the open's %x", after, before)
		}
	})
}

func TestChangeCarriesOpenEpoch(t *testing.T) {
	var f metaFault
	var seen changes
	var hookEpoch [16]byte
	o := bolttabletest.WithFaults(storeOptions(), f.faults())
	o.OnCommit = seen.onCommit
	path, s, users := liveStore(t)
	l := newLive(t, path, s, o)
	mustOnOpen(t, l, func(ctx context.Context, db *bolttable.DB, _ bolttable.Report) error {
		hookEpoch = db.Epoch()
		return db.Update(ctx, putRow(users, 1, 1))
	})
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Update(t.Context(), putRow(users, 2, 2)); err != nil {
		t.Fatal(err)
	}
	epoch := l.Epoch()
	f.armed.Store(true)
	wantUnknown(t, "the faulted commit", l.Update(t.Context(), putRow(users, 3, 3)))
	got := seen.all()
	if len(got) != 3 {
		t.Fatalf("OnCommit received %+v, want the hook's change, the admitted one and a gap", got)
	}
	if hookEpoch != epoch || got[0].Epoch != hookEpoch {
		t.Errorf("the hook's change carries %x, the hook's DB %x, Live.Epoch %x; want all equal", got[0].Epoch, hookEpoch, epoch)
	}
	if got[1].Epoch != epoch {
		t.Errorf("the admitted change carries %x, want Live.Epoch %x", got[1].Epoch, epoch)
	}
	if got[2].Reserved == nil || got[2].Reserved.Kind != bolttable.ReservedGap || got[2].Epoch != epoch {
		t.Errorf("the gap change = %+v, want ReservedGap carrying Live.Epoch %x", got[2], epoch)
	}
	if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
		p, err := r.Since(0, 10)
		for _, c := range p.Changes {
			if c.Epoch != ([16]byte{}) {
				t.Errorf("Since's revision %d carries epoch %x, want zero", c.Rev, c.Epoch)
			}
		}
		if err == nil && len(p.Changes) < 2 {
			t.Errorf("Since(0) = %+v, want the two committed changes", p)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Run("a Tx.Clear's mark", testClearMarkEpoch)
}
