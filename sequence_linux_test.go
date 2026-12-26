package bolttable_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	txDoneCases = append(txDoneCases,
		txDoneCase{name: "NextID", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			_, err := f.users.NextID(tx)
			return err
		}},
		txDoneCase{name: "RaiseSequence", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			return f.users.RaiseSequence(tx, 100)
		}},
		txDoneCase{name: "Sequence", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			_, err := f.users.Sequence(r)
			return err
		}},
	)
	laterMutations = append(laterMutations,
		laterMutation{name: "NextID", call: func(s *poisonStore, tx *bolttable.Tx) error {
			_, err := s.users.NextID(tx)
			return err
		}},
		laterMutation{name: "RaiseSequence", call: func(s *poisonStore, tx *bolttable.Tx) error {
			return s.users.RaiseSequence(tx, 100)
		}},
	)
	poisonCases = append(poisonCases,
		poisonCase{
			name: "ErrSequenceExhausted from NextID", want: wantIs(bolttable.ErrSequenceExhausted),
			setup: func(t *testing.T, s *poisonStore) {
				if err := update(t, s.db, func(tx *bolttable.Tx) error { return s.users.RaiseSequence(tx, math.MaxUint64) }); err != nil {
					t.Fatal(err)
				}
			},
			fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
				_, err := s.users.NextID(tx)
				return err
			},
		},
		poisonCase{name: "ErrMisuse from NextID on a table of another schema", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			_, err := s.foreign.NextID(tx)
			return err
		}},
		poisonCase{name: "ErrMisuse from RaiseSequence on a table of another schema", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			return s.foreign.RaiseSequence(tx, 100)
		}},
		poisonCase{name: "ErrInternal from a sequence write the engine refuses", want: wantIs(bolttable.ErrInternal), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			defer bolttable.SetBucketWriteFault(1, bolterrors.ErrTxNotWritable)()
			return s.users.RaiseSequence(tx, 100)
		}},
	)
}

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

// sequence answers tb's Sequence in a View of db.
func sequence[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V]) uint64 {
	t.Helper()
	var seq uint64
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if seq, err = tb.Sequence(r); err != nil {
			t.Fatalf("Sequence: %v", err)
		}
	})
	return seq
}

func raise[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V], floor uint64) {
	t.Helper()
	if err := update(t, db, func(tx *bolttable.Tx) error { return tb.RaiseSequence(tx, floor) }); err != nil {
		t.Fatalf("RaiseSequence(%d): %v", floor, err)
	}
}

func wantNext[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V], want uint64) {
	t.Helper()
	if got := nextID(t, db, tb); got != want {
		t.Errorf("NextID = %d, want %d", got, want)
	}
}

func TestNextIDStartsAtOneAndRises(t *testing.T) {
	t.Run("Uint64Key", func(t *testing.T) {
		f := newFixture(t)
		for want := uint64(1); want <= 3; want++ {
			wantNext(t, f.db, f.users, want)
		}
	})
	t.Run("BytesKey", func(t *testing.T) {
		f := newFixture(t)
		for want := uint64(1); want <= 3; want++ {
			wantNext(t, f.db, f.notes, want)
		}
	})
	t.Run("several in one transaction", func(t *testing.T) {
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
		}); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(got) != "[1 2 3]" {
			t.Errorf("IDs = %v, want [1 2 3]", got)
		}
	})
}

func TestExplicitKeyRaisesSequence(t *testing.T) {
	t.Run("Put above the sequence", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 10, user{Email: "a@x"})
		if got := sequence(t, f.db, f.users); got != 10 {
			t.Errorf("Sequence after a Put at 10 = %d, want 10", got)
		}
		wantNext(t, f.db, f.users, 11)
	})
	t.Run("Put below the sequence", func(t *testing.T) {
		f := newFixture(t)
		raise(t, f.db, f.users, 20)
		mustPut(t, f, 10, user{Email: "a@x"})
		if got := sequence(t, f.db, f.users); got != 20 {
			t.Errorf("Sequence after a Put at 10 below 20 = %d, want 20", got)
		}
	})
	t.Run("key 0 raises nothing", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 0, user{Email: "a@x"})
		if got := sequence(t, f.db, f.users); got != 0 {
			t.Errorf("Sequence after a Put at 0 = %d, want 0", got)
		}
	})
	t.Run("a rolled-back Put raises nothing", func(t *testing.T) {
		f := newFixture(t)
		errStop := errors.New("stop")
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			if err := f.users.Put(tx, 10, &user{Email: "a@x"}); err != nil {
				return err
			}
			return errStop
		})
		if !errors.Is(err, errStop) {
			t.Fatalf("Update = %v, want errStop", err)
		}
		wantNext(t, f.db, f.users, 1)
	})
	t.Run("BytesKey Put leaves the sequence alone", func(t *testing.T) {
		f := newFixture(t)
		mustPutIn(t, f.db, f.notes, binary.BigEndian.AppendUint64(nil, 99), user{Name: "n"})
		if got := sequence(t, f.db, f.notes); got != 0 {
			t.Errorf("Sequence after a BytesKey Put = %d, want 0", got)
		}
	})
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

func TestSequenceExhausted(t *testing.T) {
	f := newFixture(t)
	mustPut(t, f, math.MaxUint64, user{Email: "top@x"})
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		_, err := f.users.NextID(tx)
		return err
	})
	if !errors.Is(err, bolttable.ErrSequenceExhausted) {
		t.Fatalf("NextID at the top = %v, want ErrSequenceExhausted", err)
	}
	if c, ok := bolttable.OutageClass(err); !ok || c != bolttable.ClassUnwritable {
		t.Errorf("OutageClass = %v, %v, want unwritable", c, ok)
	}
	if got := sequence(t, f.db, f.users); got != math.MaxUint64 {
		t.Errorf("Sequence after exhaustion = %d, want MaxUint64", got)
	}
}

func TestRolledBackIDsAreGivenBack(t *testing.T) {
	f := newFixture(t)
	errStop := errors.New("stop")
	var given uint64
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		var err error
		if given, err = f.users.NextID(tx); err != nil {
			return err
		}
		return errStop
	})
	if !errors.Is(err, errStop) {
		t.Fatalf("Update = %v, want errStop", err)
	}
	if given != 1 {
		t.Fatalf("rolled-back NextID = %d, want 1", given)
	}
	wantNext(t, f.db, f.users, 1)
	wantNext(t, f.db, f.users, 2)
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
	if seq := sequence(t, f.db, f.users); seq != 1 {
		t.Errorf("Sequence = %d, want 1", seq)
	}
}

func TestRaiseSequence(t *testing.T) {
	t.Run("above the sequence", func(t *testing.T) {
		f := newFixture(t)
		raise(t, f.db, f.users, 41)
		wantNext(t, f.db, f.users, 42)
	})
	t.Run("at or below changes nothing", func(t *testing.T) {
		f := newFixture(t)
		raise(t, f.db, f.users, 5)
		raise(t, f.db, f.users, 5)
		raise(t, f.db, f.users, 3)
		if got := sequence(t, f.db, f.users); got != 5 {
			t.Errorf("Sequence = %d, want 5", got)
		}
	})
	t.Run("a rolled-back raise is given back", func(t *testing.T) {
		f := newFixture(t)
		errStop := errors.New("stop")
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			if err := f.users.RaiseSequence(tx, 100); err != nil {
				return err
			}
			return errStop
		})
		if !errors.Is(err, errStop) {
			t.Fatalf("Update = %v, want errStop", err)
		}
		wantNext(t, f.db, f.users, 1)
	})
	t.Run("to the top", func(t *testing.T) {
		f := newFixture(t)
		raise(t, f.db, f.notes, math.MaxUint64)
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			_, err := f.notes.NextID(tx)
			return err
		})
		if !errors.Is(err, bolttable.ErrSequenceExhausted) {
			t.Errorf("NextID after a raise to the top = %v, want ErrSequenceExhausted", err)
		}
	})
	t.Run("after the run", func(t *testing.T) {
		f := newFixture(t)
		var kept *bolttable.Tx
		if err := update(t, f.db, func(tx *bolttable.Tx) error { kept = tx; return nil }); err != nil {
			t.Fatal(err)
		}
		if err := f.users.RaiseSequence(kept, 9); !errors.Is(err, bolttable.ErrTxDone) {
			t.Errorf("RaiseSequence after the run = %v, want ErrTxDone", err)
		}
		if _, err := f.users.NextID(kept); !errors.Is(err, bolttable.ErrTxDone) {
			t.Errorf("NextID after the run = %v, want ErrTxDone", err)
		}
	})
	t.Run("a table of another schema", func(t *testing.T) {
		f, other := newFixture(t), newFixture(t)
		err := update(t, f.db, func(tx *bolttable.Tx) error { return other.users.RaiseSequence(tx, 9) })
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("RaiseSequence of another schema's table = %v, want ErrMisuse", err)
		}
		err = update(t, f.db, func(tx *bolttable.Tx) error { _, err := other.users.NextID(tx); return err })
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("NextID of another schema's table = %v, want ErrMisuse", err)
		}
	})
}

func TestSequenceReadsCurrent(t *testing.T) {
	f := newFixture(t)
	if got := sequence(t, f.db, f.users); got != 0 {
		t.Errorf("Sequence of a new table = %d, want 0", got)
	}
	nextID(t, f.db, f.users)
	if got := sequence(t, f.db, f.users); got != 1 {
		t.Errorf("Sequence after NextID = %d, want 1", got)
	}
	mustPut(t, f, 30, user{Email: "a@x"})
	if got := sequence(t, f.db, f.users); got != 30 {
		t.Errorf("Sequence after a Put at 30 = %d, want 30", got)
	}
	inside := make(chan struct{})
	release := make(chan struct{})
	held := make(chan uint64, 2)
	go func() {
		_ = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
			before, _ := f.users.Sequence(r)
			close(inside)
			<-release
			after, _ := f.users.Sequence(r)
			held <- before
			held <- after
			return nil
		})
	}()
	<-inside
	raise(t, f.db, f.users, 50)
	close(release)
	if before, after := <-held, <-held; before != 30 || after != 30 {
		t.Errorf("a read begun before a commit answered %d then %d, want 30 both times", before, after)
	}
	if got := sequence(t, f.db, f.users); got != 50 {
		t.Errorf("Sequence after the raise = %d, want 50", got)
	}
	var kept *bolttable.ReadTx
	view(t, f.db, func(r *bolttable.ReadTx) { kept = r })
	if _, err := f.users.Sequence(kept); !errors.Is(err, bolttable.ErrTxDone) {
		t.Errorf("Sequence after the read = %v, want ErrTxDone", err)
	}
}

// appUint64 embeds Uint64Key with its own format and methods, so it is an
// app codec whose key bytes the library does not read as an ID.
type appUint64 struct{ bolttable.Uint64Key }

func (appUint64) Format() string                        { return "dev.app.uint64" }
func (appUint64) Revision() string                      { return "1" }
func (appUint64) AppendKey(dst []byte, k uint64) []byte { return binary.BigEndian.AppendUint64(dst, k) }

func (appUint64) ParseKey(b []byte) (uint64, error) {
	if len(b) != 8 {
		return 0, errors.New("not 8 bytes")
	}
	return binary.BigEndian.Uint64(b), nil
}

// inheritsUint64 embeds Uint64Key and inherits its reserved format.
type inheritsUint64 struct{ bolttable.Uint64Key }

func TestOnlyUint64KeyRaisesSequence(t *testing.T) {
	t.Run("an app codec embedding Uint64Key", func(t *testing.T) {
		var tasks *bolttable.Table[uint64, user]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			var err error
			tasks, err = bolttable.DefineTable(ns, 't', "tasks", appUint64{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.tasks"})
			if err != nil {
				t.Fatal(err)
			}
		})
		mustPutIn(t, db, tasks, 5, user{Name: "five"})
		if got := sequence(t, db, tasks); got != 0 {
			t.Errorf("Sequence after an app codec's Put at 5 = %d, want 0", got)
		}
		wantNext(t, db, tasks, 1)
	})
	t.Run("an embedder inheriting the reserved format", func(t *testing.T) {
		ns := mustNamespace(t, mustSchema(t, "app"), "app", bolttable.NamespaceOptions{ID: "app"})
		_, err := bolttable.DefineTable(ns, 't', "tasks", inheritsUint64{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.tasks"})
		wantMisuse(t, "Uint64Key embedder", err, `"app.tasks"`, `"bolttable.uint64"`)
	})
	t.Run("Uint64Key", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 5, user{Email: "a@x"})
		wantNext(t, f.db, f.users, 6)
	})
}

// TestNextIDNeverMeetsARow: the stored sequence has no checksum, so one
// changed bit of it never hands out the ID of a row that is there. A changed
// bit in a row's key does not carry the numbers away.
func TestNextIDNeverMeetsARow(t *testing.T) {
	for _, c := range []struct {
		name string
		rows []uint64
		seq  uint64
		want []uint64
	}{
		{"a sequence below its rows", []uint64{28, 29, 30, 60}, 60 ^ 1<<5, []uint64{61, 62}},
		{"a sequence below a gap", []uint64{30, 60}, 60 ^ 1<<5, []uint64{29, 61}},
		{"a key above its sequence", []uint64{59, 60 ^ 1<<62}, 60, []uint64{61, 62}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := newStore(t)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				rows := usersRows(tx)
				for _, k := range c.rows {
					if err := rows.Put(u64(k), []byte(`{"n":1}`)); err != nil {
						return err
					}
				}
				return rows.SetSequence(c.seq)
			})
			s, users, err := newStoreTables()
			if err != nil {
				t.Fatal(err)
			}
			db, err := bolttable.Open(t.Context(), path, s, storeOptions())
			if err != nil {
				t.Fatal(err)
			}
			closeAtEnd(t, db)
			for _, want := range c.want {
				wantNext(t, db, users, want)
			}
		})
	}
}
