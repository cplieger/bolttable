package bolttable_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// nextID allocates one ID of tb in its own committed Update.
func nextID[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V]) uint64 {
	t.Helper()
	var id uint64
	if err := update(t, db, func(tx *bolttable.Tx) error {
		var err error
		id, err = tb.NextID(tx)
		return err
	}); err != nil {
		t.Fatalf("NextID: %v", err)
	}
	return id
}

func wantNext[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V], want uint64) {
	t.Helper()
	if got := nextID(t, db, tb); got != want {
		t.Errorf("NextID = %d, want %d", got, want)
	}
}

func TestDeletingHighestIDNeverReissues(t *testing.T) {
	f := newFixture(t)
	for range 2 {
		id := nextID(t, f.db, f.users)
		mustPut(t, f, id, user{Email: fmt.Sprintf("%d@x", id)})
	}
	if !mustDelete(t, f, 2) {
		t.Fatal("Delete of row 2 answered false")
	}
	wantNext(t, f.db, f.users, 3)
	mustPut(t, f, 7, user{Email: "7@x"})
	mustDelete(t, f, 7)
	wantNext(t, f.db, f.users, 8)
}

// A Batch member whose group reran keeps only the ID its last run
// allocated.
func TestBatchRerunGivesIDsBack(t *testing.T) {
	f := newFixture(t)
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	var runs []uint64
	got := joinInOrder(t, f.db, nil,
		func(tx *bolttable.Tx) error {
			id, err := f.users.NextID(tx)
			runs = append(runs, id)
			return err
		},
		func(*bolttable.Tx) error { return errors.New("member refuses") })
	if err := await(t, got[0], "the allocating member"); err != nil {
		t.Fatalf("allocating member = %v", err)
	}
	if err := await(t, got[1], "the failing member"); err == nil {
		t.Fatal("failing member answered nil")
	}
	if len(runs) < 2 || runs[len(runs)-1] != 1 {
		t.Errorf("IDs per run = %v, want the last run to allocate 1 again", runs)
	}
	wantNext(t, f.db, f.users, 2)
}

// appUint64 embeds Uint64Key with its own format and methods, so it is an
// app codec whose key bytes the library does not read as an ID.
type appUint64 struct {
	//deadset:ignore DS1003 -- the embedding is the case under test
	bolttable.Uint64Key
}

func (appUint64) Format() string { return "dev.app.uint64" }

func (appUint64) AppendKey(dst []byte, k uint64) []byte { return binary.BigEndian.AppendUint64(dst, k) }

func (appUint64) ParseKey(b []byte) (uint64, error) {
	if len(b) != 8 {
		return 0, errors.New("not 8 bytes")
	}
	return binary.BigEndian.Uint64(b), nil
}

func TestNextIDStartsAtOneAndRises(t *testing.T) {
	f := newFixture(t)
	var got []uint64
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		for range 3 {
			id, err := f.users.NextID(tx)
			if err != nil {
				return err
			}
			got = append(got, id)
		}
		return nil
	}); err != nil || fmt.Sprint(got) != "[1 2 3]" {
		t.Errorf("IDs of one transaction = %v, %v, want [1 2 3]", got, err)
	}
	wantNext(t, f.db, f.users, 4)
	wantNext(t, f.db, f.notes, 1)
}

func TestExplicitKeyRaisesSequence(t *testing.T) {
	f := newFixture(t)
	mustPut(t, f, 0, user{Name: "zero"})
	wantNext(t, f.db, f.users, 1)
	mustPut(t, f, 10, user{Name: "ten"})
	wantNext(t, f.db, f.users, 11)
	mustPut(t, f, 5, user{Name: "five"})
	wantNext(t, f.db, f.users, 12)
	mustPutIn(t, f.db, f.notes, u64(99), user{Name: "a key of bytes is no number"})
	wantNext(t, f.db, f.notes, 1)

	errStop := errors.New("stop")
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		_, err := f.users.NextID(tx)
		return errors.Join(err, f.users.Put(tx, 50, &user{Name: "fifty"}), errStop)
	}); !errors.Is(err, errStop) {
		t.Fatalf("Update = %v, want errStop", err)
	}
	wantNext(t, f.db, f.users, 13) // what was rolled back is given back

	mustPut(t, f, math.MaxUint64, user{Name: "top"})
	if err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.users.NextID(tx); return err }); !errors.Is(err, bolttable.ErrSequenceExhausted) {
		t.Errorf("NextID at the top = %v, want ErrSequenceExhausted", err)
	}
}

func TestAppCodecRaisesNoSequence(t *testing.T) {
	var tasks *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tasks = bolttable.Must(bolttable.DefineTable(ns, "tasks", appUint64{}, bolttable.JSON[user](), bolttable.TableOptions{ID: "app.tasks"}))
	})
	mustPutIn(t, db, tasks, 5, user{Name: "five"})
	wantNext(t, db, tasks, 1)
}
