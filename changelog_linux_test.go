package bolttable_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// logState reads db's head record and every stored log key.
func logState(t *testing.T, db *bolttable.DB) (head, lastMark uint64, revs []uint64) {
	t.Helper()
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if head, lastMark, revs, err = bolttable.LogRevisions(r); err != nil {
			t.Fatal(err)
		}
	})
	return head, lastMark, revs
}

func TestRevisionsAreConsecutive(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	db, users := callbackStore(t, o)
	if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Fatal(err)
	}
	appErr := errors.New("app")
	var failed atomic.Bool
	chs := joinInOrder(t, db, nil,
		putRow(users, 10, 10),
		func(tx *bolttable.Tx) error {
			if failed.CompareAndSwap(false, true) {
				return appErr
			}
			return putRow(users, 11, 11)(tx)
		},
		putRow(users, 12, 12),
	)
	for i, ch := range chs {
		if err := answer(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v, want nil", i, err)
		}
	}
	if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return bolttable.TxPut(tx, []byte("raw"), []byte("v")) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), putRow(users, 2, 2)); err != nil {
		t.Fatal(err)
	}
	head, lastMark, revs := logState(t, db)
	if head != 5 || lastMark != 0 || !slices.Equal(revs, []uint64{1, 2, 3, 4, 5}) {
		t.Fatalf("head %d, lastmark %d, log %v; want head 5, no mark and revisions 1 to 5", head, lastMark, revs)
	}
	revOf := map[uint64]uint64{}
	for _, c := range seen.all() {
		for _, s := range c.Subjects {
			k, err := users.Key(s)
			if err != nil {
				t.Fatal(err)
			}
			revOf[k] = c.Rev
		}
	}
	if revOf[10] != 2 || revOf[12] != 3 || revOf[11] != 4 {
		t.Errorf("revisions by key %v, want the group's members at 2 and 3 in join order, its solo run at 4", revOf)
	}
}

func TestLogEntryLayout(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := tx.Mark("mk"); err != nil {
			return err
		}
		return users.Put(tx, 1, &row{N: 1})
	}); err != nil {
		t.Fatal(err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		head, err := bolttable.HeadRecord(r)
		want := []byte{0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0}
		if err != nil || string(head) != string(want) {
			t.Errorf("head record %x (%v), want 16 bytes: revision 1, lastmark 0", head, err)
		}
		entry := bolttable.LogEntry(r, 1)
		want = []byte{0, 1, 9, 'u', 0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 'm', 'k'}
		if string(entry) != string(want) {
			t.Errorf("log entry 1 = %x, want kind 0, one 9-byte subject and one mark, each length-delimited", entry)
		}
	})
}

func TestRevisionsStopBelow2To63(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	const top = 1<<63 - 1
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return bolttable.SetHead(tx, top, 0) }); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if err := db.Update(t.Context(), putRow(users, 1, 1)); !errors.Is(err, bolttable.ErrSequenceExhausted) {
			t.Errorf("commit %d at head 2^63-1 = %v, want ErrSequenceExhausted", i, err)
		}
	}
	if head, _, revs := logState(t, db); head != top || len(revs) != 0 {
		t.Errorf("head %d with log %v, want the head unchanged and nothing logged", head, revs)
	}
	if storedRow(t, db, users, 1) {
		t.Error("the refused commit stored its row")
	}
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, _, err := users.Get(r, 1)
		return err
	}); err != nil {
		t.Errorf("a read at head 2^63-1 = %v, want it served", err)
	}
}

func TestDeliveryOrder(t *testing.T) {
	var got events
	var syncs *syncSeam
	o := storeOptions()
	o.OnCommit = func(_ context.Context, c bolttable.Change) {
		_, returned, _ := syncs.counts()
		got.add("commit %d after %d returned Commits", c.Rev, returned)
	}
	db, users, path := callbackStoreAt(t, o)
	syncs = countSyncs(t, path)
	for k := uint64(1); k <= 2; k++ {
		if err := db.Update(t.Context(), afterCommit(users, k, func(context.Context) { got.add("after %d", k) })); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"commit 1 after 1 returned Commits", "after 1", "commit 2 after 2 returned Commits", "after 2"}
	if g := got.all(); !slices.Equal(g, want) {
		t.Errorf("delivery %q, want %q", g, want)
	}
}

func TestScanStopsWhenContextEnds(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for k := uint64(1); k <= 600; k++ {
			if err := users.Put(tx, k, &row{N: int(k)}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Run("cancelled during the scan", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls, atCancel int
		err := db.View(ctx, func(r *bolttable.ReadTx) error {
			return users.Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) {
				calls++
				if calls == 10 {
					cancel()
					atCancel = calls
				}
				return true, nil
			})
		})
		if !errors.Is(err, context.Canceled) || calls-atCancel > 256 {
			t.Errorf("Scan = %v after %d calls (cancelled at %d), want context.Canceled within 256 rows", err, calls, atCancel)
		}
	})
	t.Run("ended before the first row", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		var calls int
		err := db.View(ctx, func(r *bolttable.ReadTx) error {
			cancel()
			return users.Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) {
				calls++
				return true, nil
			})
		})
		if !errors.Is(err, context.Canceled) || calls != 0 {
			t.Errorf("Scan = %v after %d calls, want context.Canceled before any row", err, calls)
		}
	})
}
