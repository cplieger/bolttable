package bolttable_test

import (
	"bytes"
	"errors"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	txDoneCases = append(txDoneCases, txDoneCase{name: "DeleteDamaged", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		_, err := f.users.DeleteDamaged(tx, 1)
		return err
	}})
	writePaths = append(writePaths, writePath{name: "DeleteDamaged", run: func(t *testing.T, f *fixture) {
		plantRow(t, f.db, f.users, u64(2), []byte("{not json"))
		if deleted, err := deleteDamaged(t, f.db, f.users, 2); err != nil || !deleted {
			t.Fatalf("DeleteDamaged = %v, %v, want true, nil", deleted, err)
		}
	}})
	laterMutations = append(laterMutations, laterMutation{name: "DeleteDamaged", call: func(s *poisonStore, tx *bolttable.Tx) error {
		_, err := s.users.DeleteDamaged(tx, 1)
		return err
	}})
	poisonCases = append(poisonCases,
		poisonCase{
			name: "a corrupt cascade child under DeleteDamaged", want: wantCorruptWhat(bolttable.CorruptRowValue),
			setup: func(t *testing.T, s *poisonStore) {
				rawUser(t, s, u64(7), s.users)
				rawUser(t, s, append(u64(7), 'x'), s.notes)
			},
			fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
				_, err := s.users.DeleteDamaged(tx, 7)
				return err
			},
		},
		poisonCase{name: "ErrMisuse from DeleteDamaged on a table of another schema", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, s *poisonStore, tx *bolttable.Tx) error {
			_, err := s.foreign.DeleteDamaged(tx, 1)
			return err
		}},
	)
	corruptProducerCases = append(corruptProducerCases,
		corruptProducerCase{name: "Counter.Total of a flagged counter over a row that does not decode", run: func(t *testing.T) (bolttable.CorruptError, error) {
			f := seeded(t)
			plantRow(t, f.db, f.users, u64(7), []byte("{"))
			if _, err := deleteDamaged(t, f.db, f.users, 7); err != nil {
				t.Fatal(err)
			}
			plantRow(t, f.db, f.users, u64(8), []byte("{"))
			_, err := totalErr(t, f.db, f.count)
			return undecodable(t, f, 8), err
		}},
		corruptProducerCase{name: "Counter.Total of a flagged counter over a nested bucket under a codec that decodes any bytes", run: func(t *testing.T) (bolttable.CorruptError, error) {
			db, _, tb, c := emptiesStore(t)
			if err := update(t, db, func(tx *bolttable.Tx) error {
				if err := bolttable.SetDriftFlag(tx, c); err != nil {
					return err
				}
				return bolttable.PutNestedBucket(tx, tb, u64(1))
			}); err != nil {
				t.Fatal(err)
			}
			_, err := totalErr(t, db, c)
			return emptiesUndecodable(t, db, 1), err
		}},
		corruptProducerCase{name: "DeleteUnparsableRows over a nested bucket under a codec that decodes any bytes", run: func(t *testing.T) (bolttable.CorruptError, error) {
			db, path, tb, _ := emptiesStore(t)
			if err := update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, tb, u64(1)) }); err != nil {
				t.Fatal(err)
			}
			want := emptiesUndecodable(t, db, 1)
			closeDB(t, db)
			_, err := bolttable.DeleteUnparsableRows(t.Context(), path, emptiesSchema(t), lockedOptions(t, path), "app.empties")
			return want, err
		}},
		corruptProducerCase{name: "a Put whose counter total write meets a nested bucket", run: func(t *testing.T) (bolttable.CorruptError, error) {
			s := newPoisonStore(t)
			err := update(t, s.db, func(tx *bolttable.Tx) error {
				// The Put's fourth bucket write is weight's total: after
				// the row, its by_email entry and the sequence raise.
				defer bolttable.SetBucketWriteFault(4, bolterrors.ErrIncompatibleValue)()
				return s.users.Put(tx, 2, &user{Email: "b@x", Name: "b"})
			})
			return bolttable.CorruptError{Namespace: "app", Table: "users", Index: "weight", What: bolttable.CorruptTotal}, err
		}},
		corruptProducerCase{name: "DeleteUnparsableRows over a row that does not decode", run: func(t *testing.T) (bolttable.CorruptError, error) {
			path, s, _ := unparsableStore(t)
			o := lockedOptions(t, path)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				return tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket([]byte("r")).Put(u64(2), []byte("{not json"))
			})
			_, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users")
			return bolttable.CorruptError{
				Namespace: "app", Table: "users", Key: fileFingerprint(t, path, u64(2)), What: bolttable.CorruptRowValue,
				Subject: append(bolttable.Subject("u"), u64(2)...),
			}, err
		}},
	)
}

// fileFingerprint answers b's keyed fingerprint in the file at path.
func fileFingerprint(t *testing.T, path string, b []byte) string {
	t.Helper()
	var fp string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		fp = bolttable.FileFingerprint(tx, b)
		return nil
	})
	return fp
}

func deleteDamaged[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V], k K) (bool, error) {
	t.Helper()
	var deleted bool
	err := update(t, db, func(tx *bolttable.Tx) (err error) {
		deleted, err = tb.DeleteDamaged(tx, k)
		return err
	})
	return deleted, err
}

// flagged reports whether c's drift flag is set in a View of db.
func flagged[K, V any](t *testing.T, db *bolttable.DB, c *bolttable.Counter[K, V]) bool {
	t.Helper()
	var set bool
	view(t, db, func(r *bolttable.ReadTx) { set = bolttable.DriftFlagged(r, c) })
	return set
}

// storedTotal answers the total stored for c, whatever its flag.
func storedTotal[K, V any](t *testing.T, db *bolttable.DB, c *bolttable.Counter[K, V]) int64 {
	t.Helper()
	var n int64
	var ok bool
	view(t, db, func(r *bolttable.ReadTx) { n, ok = bolttable.StoredTotal(r, c) })
	if !ok {
		t.Fatal("no 8-byte total is stored")
	}
	return n
}

func wantIndexesClean(t *testing.T, db *bolttable.DB) {
	t.Helper()
	view(t, db, func(r *bolttable.ReadTx) {
		if err := bolttable.CheckIndexes(r); err != nil {
			t.Errorf("indexes: %v", err)
		}
	})
}

// driftLines answers the bolttable.drift.flagged records rec holds.
func driftLines(rec *recorder) []slog.Record {
	var out []slog.Record
	for _, r := range rec.all() {
		if r.Message == "bolttable.drift.flagged" {
			out = append(out, r)
		}
	}
	return out
}

// seedUsers writes rows 1 to 3 of the fixture and notes 1x, 1y and 2z.
func seedUsers(t *testing.T, f *fixture) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		rows := map[uint64]user{
			1: {Email: "a@x", Name: "a", Tags: []string{"t1", "t2"}},
			2: {Email: "b@x", Name: "b", Tags: []string{"t2"}},
			3: {Name: "c"},
		}
		for k, v := range rows {
			if err := f.users.Put(tx, k, &v); err != nil {
				return err
			}
		}
		for _, n := range []string{"\x00\x00\x00\x00\x00\x00\x00\x01x", "\x00\x00\x00\x00\x00\x00\x00\x01y", "\x00\x00\x00\x00\x00\x00\x00\x02z"} {
			if err := f.notes.Put(tx, []byte(n), &user{Name: n[8:]}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteDamagedRemovesEveryEntry(t *testing.T) {
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	f := fixtureWith(t, o)
	seedUsers(t, f)
	plantRow(t, f.db, f.users, u64(1), []byte("{not json"))
	if deleted, err := deleteDamaged(t, f.db, f.users, 1); err != nil || !deleted {
		t.Fatalf("DeleteDamaged = %v, %v, want true, nil", deleted, err)
	}
	if _, ok := storedRow(t, f.db, f.users, u64(1)); ok {
		t.Error("the damaged row is still stored")
	}
	if got, want := indexStored(t, f.db, f.byEmail), []bolttable.StoredEntry{uniqueEntry("b@x", 2, "b")}; !slices.EqualFunc(got, want, sameEntry) {
		t.Errorf("by_email holds %x, want %x", got, want)
	}
	if got, want := indexStored(t, f.db, f.byTag), []bolttable.StoredEntry{tagEntry("t2", 2)}; !slices.EqualFunc(got, want, sameEntry) {
		t.Errorf("by_tag holds %x, want %x", got, want)
	}
	for _, n := range []string{"x", "y"} {
		if _, ok := storedRow(t, f.db, f.notes, append(u64(1), n...)); ok {
			t.Errorf("the cascade left note %s of the damaged row", n)
		}
	}
	if _, ok := storedRow(t, f.db, f.notes, append(u64(2), 'z')); !ok {
		t.Error("the cascade removed another row's note")
	}
	wantIndexesClean(t, f.db)
	t.Run("counters", func(t *testing.T) {
		for _, c := range []*bolttable.Counter[uint64, user]{f.count, f.tags} {
			if !flagged(t, f.db, c) {
				t.Error("a counter of the damaged row's table has no drift flag")
			}
		}
		if got := total(t, f.db, f.count); got != 2 {
			t.Errorf("Total(count) = %d, want the rows' sum 2", got)
		}
		if got := total(t, f.db, f.tags); got != 1 {
			t.Errorf("Total(tags) = %d, want the rows' sum 1", got)
		}
		if got := storedTotal(t, f.db, f.count); got != 3 {
			t.Errorf("stored count = %d, want 3 left as it was", got)
		}
		notesCount := counterOf(t, f.notes)
		if flagged(t, f.db, notesCount) {
			t.Error("the notes counter, whose rows all decode, is flagged")
		}
	})
	t.Run("log", func(t *testing.T) {
		lines := driftLines(rec)
		if len(lines) != 1 {
			t.Fatalf("%d drift.flagged lines, want 1", len(lines))
		}
		a := attrs(lines[0])
		if lines[0].Level != slog.LevelWarn || a["table_id"].String() != "app.users" || a["code"].String() != "delete_damaged" {
			t.Errorf("drift.flagged = %v %v, want warn with table_id app.users and code delete_damaged", lines[0].Level, a)
		}
	})
}

func TestDeleteDamagedRemovesANestedBucket(t *testing.T) {
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	f := fixtureWith(t, o)
	seedUsers(t, f)
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, f.users, u64(1)) }); err != nil {
		t.Fatal(err)
	}
	_, _, err := getUser(t, f, 1)
	wantCorrupt(t, "Get over the nested bucket", err, bolttable.CorruptRowValue, "", fingerprintIn(t, f.db, u64(1)))
	if deleted, err := deleteDamaged(t, f.db, f.users, 1); err != nil || !deleted {
		t.Fatalf("DeleteDamaged = %v, %v, want true, nil", deleted, err)
	}
	if _, found, err := getUser(t, f, 1); err != nil || found {
		t.Errorf("Get after DeleteDamaged = %v, %v, want not found", found, err)
	}
	if got, want := indexStored(t, f.db, f.byEmail), []bolttable.StoredEntry{uniqueEntry("b@x", 2, "b")}; !slices.EqualFunc(got, want, sameEntry) {
		t.Errorf("by_email holds %x, want %x", got, want)
	}
	if got, want := indexStored(t, f.db, f.byTag), []bolttable.StoredEntry{tagEntry("t2", 2)}; !slices.EqualFunc(got, want, sameEntry) {
		t.Errorf("by_tag holds %x, want %x", got, want)
	}
	for _, n := range []string{"x", "y"} {
		if _, ok := storedRow(t, f.db, f.notes, append(u64(1), n...)); ok {
			t.Errorf("the cascade left note %s of the nested bucket's key", n)
		}
	}
	if _, ok := storedRow(t, f.db, f.notes, append(u64(2), 'z')); !ok {
		t.Error("the cascade removed another row's note")
	}
	for _, c := range []*bolttable.Counter[uint64, user]{f.count, f.tags} {
		if !flagged(t, f.db, c) {
			t.Error("a counter of the nested bucket's table has no drift flag")
		}
	}
	if n := len(driftLines(rec)); n != 1 {
		t.Errorf("%d drift.flagged lines, want 1", n)
	}
}

// counterOf answers notes' counter count, which the fixture keeps no
// field for.
func counterOf(t *testing.T, notes *bolttable.Table[[]byte, user]) *bolttable.Counter[[]byte, user] {
	t.Helper()
	c := bolttable.CounterNamed(notes, "count")
	if c == nil {
		t.Fatal("app.notes declares no counter count")
	}
	return c
}

func sameEntry(a, b bolttable.StoredEntry) bool {
	return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
}

func TestDeleteDamagedRolledBackLogsNothing(t *testing.T) {
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	f := fixtureWith(t, o)
	seedUsers(t, f)
	plantRow(t, f.db, f.users, u64(1), []byte("{not json"))
	stop := errors.New("stop")
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		if _, err := f.users.DeleteDamaged(tx, 1); err != nil {
			return err
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("Update = %v, want fn's error", err)
	}
	if n := len(driftLines(rec)); n != 0 {
		t.Errorf("a rolled-back DeleteDamaged logged %d drift.flagged lines", n)
	}
	if flagged(t, f.db, f.count) {
		t.Error("a rolled-back DeleteDamaged left a flag")
	}
	if _, ok := storedRow(t, f.db, f.users, u64(1)); !ok {
		t.Error("a rolled-back DeleteDamaged removed the row")
	}
}

// TestDriftLineAndStampCommitTogether runs an Update that stamps and
// flags the table's counters: a commit keeps the stamp record and logs
// one drift.flagged line, and a rollback or a failed commit does neither
// and leaves the next stamp above the last committed one.
func TestDriftLineAndStampCommitTogether(t *testing.T) {
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	f := fixtureWith(t, o)
	seedUsers(t, f)
	for k := range uint64(3) {
		plantRow(t, f.db, f.users, u64(k+1), []byte("{not json"))
	}
	last := stampOnce(t, f.db, stampBase)
	stampAndDelete := func(k uint64, now time.Time, answer error) (time.Time, error) {
		var at time.Time
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			if err := tx.SetOp(bolttable.Op{Now: now}); err != nil {
				return err
			}
			var err error
			if at, err = tx.Stamp(); err != nil {
				return err
			}
			if _, err := f.users.DeleteDamaged(tx, k); err != nil {
				return err
			}
			return answer
		})
		return at, err
	}
	stop := errors.New("stop")
	if _, err := stampAndDelete(1, stampBase.Add(time.Hour), stop); !errors.Is(err, stop) {
		t.Fatalf("the rolled-back Update = %v, want fn's error", err)
	}
	errCommit := errors.New("the engine commit fails")
	restore := bolttable.SetCommitHook(func(func() error) error { return errCommit })
	t.Cleanup(restore)
	_, err := stampAndDelete(2, stampBase.Add(2*time.Hour), nil)
	restore()
	if !errors.Is(err, bolttable.ErrCommit) {
		t.Fatalf("the Update whose commit fails = %v, want ErrCommit", err)
	}
	if n := len(driftLines(rec)); n != 0 {
		t.Errorf("a rollback and a failed commit logged %d drift.flagged lines, want none", n)
	}
	wantRecord(t, f.db, last)
	if flagged(t, f.db, f.count) {
		t.Error("an Update that did not commit left a drift flag")
	}
	at, err := stampAndDelete(3, stampBase.Add(-time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := last.Add(time.Millisecond); !at.Equal(want) {
		t.Errorf("the stamp after two uncommitted ones = %v, want %v", at, want)
	}
	wantRecord(t, f.db, at)
	if lines := driftLines(rec); len(lines) != 1 || attrs(lines[0])["table_id"].String() != "app.users" {
		t.Errorf("the committed Update logged %d drift.flagged lines, want one for app.users", len(lines))
	}
}

// item is the drift tests' row: W is its weight.
type item struct {
	W int64 `json:"w"`
}

func TestDeleteDamagedSetsDriftAndVerifyRecounts(t *testing.T) {
	var items *bolttable.Table[uint64, item]
	var sum *bolttable.Counter[uint64, item]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		items, err = bolttable.DefineTable(ns, 'i', "items", bolttable.Uint64Key{}, bolttable.JSON[item](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.items"})
		if err != nil {
			t.Fatal(err)
		}
		sum = defineCounter(t, items, "sum", func(_ uint64, v *item) (int64, error) {
			if v.W == -1 {
				return 0, errors.New("weight refused")
			}
			return v.W, nil
		})
	})
	put := func(k uint64, w int64) error {
		return update(t, db, func(tx *bolttable.Tx) error { return items.Put(tx, k, &item{W: w}) })
	}
	for k, w := range map[uint64]int64{1: math.MaxInt64 - 10, 2: 5} {
		if err := put(k, w); err != nil {
			t.Fatal(err)
		}
	}
	plantRow(t, db, items, u64(2), []byte("{not json"))
	if deleted, err := deleteDamaged(t, db, items, 2); err != nil || !deleted {
		t.Fatalf("DeleteDamaged = %v, %v, want true, nil", deleted, err)
	}
	if !flagged(t, db, sum) {
		t.Fatal("DeleteDamaged set no drift flag")
	}
	if got := total(t, db, sum); got != math.MaxInt64-10 {
		t.Errorf("Total = %d, want the rows' sum %d", got, int64(math.MaxInt64-10))
	}
	if err := put(3, 8); err != nil {
		t.Fatalf("a Put the stale total would overflow: %v", err)
	}
	if got := total(t, db, sum); got != math.MaxInt64-2 {
		t.Errorf("Total = %d, want %d", got, int64(math.MaxInt64-2))
	}
	if got := storedTotal(t, db, sum); got != math.MaxInt64-5 {
		t.Errorf("stored total = %d, want %d: the pipeline keeps no total under a flag", got, int64(math.MaxInt64-5))
	}
	t.Run("a sum outside int64", func(t *testing.T) {
		if err := put(4, 100); err != nil {
			t.Fatalf("Put: %v", err)
		}
		var err error
		view(t, db, func(r *bolttable.ReadTx) { _, err = sum.Total(r) })
		if !errors.Is(err, bolttable.ErrCounterRange) {
			t.Errorf("Total = %v, want ErrCounterRange", err)
		}
		if err := update(t, db, func(tx *bolttable.Tx) error { _, err := items.Delete(tx, 4); return err }); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a weight's error", func(t *testing.T) {
		plantRow(t, db, items, u64(5), []byte(`{"w":-1}`))
		var err error
		view(t, db, func(r *bolttable.ReadTx) { _, err = sum.Total(r) })
		if ce, ok := errors.AsType[*bolttable.CallbackError](err); !ok || ce.Kind != bolttable.CallbackCounter {
			t.Errorf("Total = %v, want the weight's *CallbackError", err)
		}
	})
	t.Run("a row that does not decode", func(t *testing.T) {
		plantRow(t, db, items, u64(5), []byte("{not json"))
		fp := fingerprintIn(t, db, u64(5))
		var err error
		view(t, db, func(r *bolttable.ReadTx) { _, err = sum.Total(r) })
		wantCorruptIn(t, "Total", err, "items", bolttable.CorruptRowValue, "", fp)
	})
}

func TestTableCorruptMatchesCore(t *testing.T) {
	f, other := newFixture(t), newFixture(t)
	seedUsers(t, f)
	plantRow(t, f.db, f.users, u64(2), []byte("{not json"))
	var core, undecodable, decoded, elsewhere *bolttable.CorruptError
	var unkeyed []*bolttable.CorruptError
	view(t, f.db, func(r *bolttable.ReadTx) {
		_, _, err := f.users.Get(r, 2)
		core, _ = errors.AsType[*bolttable.CorruptError](err)
		undecodable, decoded = f.users.Corrupt(r, 2), f.users.Corrupt(r, 1)
		for _, k := range [][]byte{nil, bytes.Repeat([]byte{'k'}, 32769)} {
			unkeyed = append(unkeyed, f.notes.Corrupt(r, k))
		}
	})
	view(t, other.db, func(r *bolttable.ReadTx) { elsewhere = other.users.Corrupt(r, 1) })
	same := func(a, b *bolttable.CorruptError) bool {
		return a.Namespace == b.Namespace && a.Table == b.Table && a.Index == b.Index && a.Key == b.Key && bytes.Equal(a.Subject, b.Subject) && a.What == b.What
	}
	if core == nil || core.What != bolttable.CorruptRowValue || !same(undecodable, core) {
		t.Fatalf("Corrupt of the row the core reports = %+v, want the core's own %+v", undecodable, core)
	}
	k, err := f.users.Key(undecodable.Subject)
	if err != nil || k != 2 {
		t.Fatalf("Table.Key of its Subject = %d, %v, want 2", k, err)
	}
	if deleted, err := deleteDamaged(t, f.db, f.users, k); err != nil || !deleted {
		t.Fatalf("DeleteDamaged of the row it names = %v, %v, want true, nil", deleted, err)
	}
	if _, ok := storedRow(t, f.db, f.users, u64(2)); ok {
		t.Error("DeleteDamaged left the row the core reports")
	}
	want := &bolttable.CorruptError{
		Namespace: core.Namespace, Table: core.Table, Key: fingerprintIn(t, f.db, u64(1)),
		Subject: bolttable.Subject(append([]byte{core.Subject[0]}, u64(1)...)), What: bolttable.CorruptRowValue,
	}
	if !same(decoded, want) {
		t.Errorf("Corrupt of a row the core codec decodes = %+v, want %+v naming row 1", decoded, want)
	}
	if k, err = f.users.Key(decoded.Subject); err != nil || k != 1 {
		t.Fatalf("Table.Key of its Subject = %d, %v, want 1", k, err)
	}
	if err := deleteErr(t, f, k); err != nil {
		t.Fatalf("Delete of the row its owner found damaged = %v, want nil", err)
	}
	if _, ok := storedRow(t, f.db, f.users, u64(1)); ok {
		t.Error("Delete left the row its owner found damaged")
	}
	if elsewhere.Key != fingerprintIn(t, other.db, u64(1)) || elsewhere.Key == decoded.Key {
		t.Errorf("Corrupt in another file keyed %q (this file %q), want that file's own fingerprint", elsewhere.Key, decoded.Key)
	}
	none := &bolttable.CorruptError{Namespace: core.Namespace, Table: "notes", What: bolttable.CorruptRowValue}
	for i, got := range unkeyed {
		if !same(got, none) {
			t.Errorf("Corrupt of key %d no row can have = %+v, want %+v with no Subject or Key", i, got, none)
		}
	}
	if got, none := f.users.Corrupt(nil, 1), (&bolttable.CorruptError{Namespace: core.Namespace, Table: core.Table, What: bolttable.CorruptRowValue}); !same(got, none) {
		t.Errorf("Corrupt with no transaction = %+v, want %+v with no Subject or Key", got, none)
	}
}

func TestDeleteDamagedKeepsDecodableRow(t *testing.T) {
	f := newFixture(t)
	seedUsers(t, f)
	plantRow(t, f.db, f.users, u64(2), []byte("{not json"))
	fp := fingerprintIn(t, f.db, u64(2))
	err := deleteErr(t, f, 2)
	wantCorrupt(t, "Delete", err, bolttable.CorruptRowValue, "", fp)
	if deleted, err := deleteDamaged(t, f.db, f.users, 2); err != nil || !deleted {
		t.Fatalf("DeleteDamaged of the damaged row = %v, %v, want true, nil", deleted, err)
	}
	mustPut(t, f, 2, user{Email: "b2@x", Name: "b2", Tags: []string{"t9"}})
	before, _ := storedRow(t, f.db, f.users, u64(2))
	beforeTotal := storedTotal(t, f.db, f.count)
	var writes []string
	restore := bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })
	t.Cleanup(restore)
	for _, k := range []uint64{2, 1, 99} {
		if deleted, err := deleteDamaged(t, f.db, f.users, k); err != nil || deleted {
			t.Errorf("DeleteDamaged(%d) = %v, %v, want false, nil", k, deleted, err)
		}
	}
	restore()
	if len(writes) != 0 {
		t.Errorf("DeleteDamaged of a decodable or absent row wrote %v", writes)
	}
	if after, ok := storedRow(t, f.db, f.users, u64(2)); !ok || !bytes.Equal(after, before) {
		t.Errorf("the replacement is %q, %v, want %q kept", after, ok, before)
	}
	if !slices.ContainsFunc(indexStored(t, f.db, f.byEmail), func(e bolttable.StoredEntry) bool { return sameEntry(e, uniqueEntry("b2@x", 2, "b2")) }) {
		t.Error("the replacement's unique entry is gone")
	}
	if !slices.ContainsFunc(indexStored(t, f.db, f.byTag), func(e bolttable.StoredEntry) bool { return sameEntry(e, tagEntry("t9", 2)) }) {
		t.Error("the replacement's tag entry is gone")
	}
	if got := storedTotal(t, f.db, f.count); got != beforeTotal {
		t.Errorf("stored count = %d, want %d", got, beforeTotal)
	}
	if got := total(t, f.db, f.count); got != 3 {
		t.Errorf("Total(count) = %d, want 3", got)
	}
	wantIndexesClean(t, f.db)
}

// deleteErr answers the error of a plain Delete of key k in its own
// Update.
func deleteErr(t *testing.T, f *fixture, k uint64) error {
	t.Helper()
	return update(t, f.db, func(tx *bolttable.Tx) error {
		_, err := f.users.Delete(tx, k)
		return err
	})
}

func TestDeleteOfUndecodableRowIsCorrupt(t *testing.T) {
	f := newFixture(t)
	seedUsers(t, f)
	plantRow(t, f.db, f.users, u64(1), []byte("{not json"))
	fp := fingerprintIn(t, f.db, u64(1))
	entries := indexStored(t, f.db, f.byTag)
	err := deleteErr(t, f, 1)
	wantCorrupt(t, "Delete", err, bolttable.CorruptRowValue, "", fp)
	if _, ok := storedRow(t, f.db, f.users, u64(1)); !ok {
		t.Error("a plain Delete removed the undecodable row")
	}
	if got := indexStored(t, f.db, f.byTag); !slices.EqualFunc(got, entries, sameEntry) {
		t.Errorf("a plain Delete changed by_tag to %x", got)
	}
	if flagged(t, f.db, f.count) {
		t.Error("a plain Delete set a drift flag")
	}
}

func TestDeleteDamagedLeavesUnsplittableEntries(t *testing.T) {
	f := newFixture(t)
	seedUsers(t, f)
	unique := bolttable.StoredEntry{Key: []byte("zz@x"), Value: []byte{0xff}}
	nonUnique := bolttable.StoredEntry{Key: []byte("no-separator"), Value: []byte{}}
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		if err := bolttable.PutRawRow(tx, f.users, u64(1), []byte("{not json")); err != nil {
			return err
		}
		if err := bolttable.PutIndexEntry(tx, f.byEmail, unique.Key, unique.Value); err != nil {
			return err
		}
		return bolttable.PutIndexEntry(tx, f.byTag, nonUnique.Key, nonUnique.Value)
	}); err != nil {
		t.Fatal(err)
	}
	if deleted, err := deleteDamaged(t, f.db, f.users, 1); err != nil || !deleted {
		t.Fatalf("DeleteDamaged = %v, %v, want true, nil", deleted, err)
	}
	if !slices.ContainsFunc(indexStored(t, f.db, f.byEmail), func(e bolttable.StoredEntry) bool { return sameEntry(e, unique) }) {
		t.Error("a unique entry that does not split was removed")
	}
	if !slices.ContainsFunc(indexStored(t, f.db, f.byTag), func(e bolttable.StoredEntry) bool { return sameEntry(e, nonUnique) }) {
		t.Error("a non-unique entry that does not split was removed")
	}
	if slices.ContainsFunc(indexStored(t, f.db, f.byEmail), func(e bolttable.StoredEntry) bool { return string(e.Key) == "a@x" }) {
		t.Error("the damaged row's own unique entry stays")
	}
}

func TestDeleteDamagedCascadeIntoDamagedChild(t *testing.T) {
	f := newFixture(t)
	seedUsers(t, f)
	child := append(u64(1), 'x')
	plantRow(t, f.db, f.notes, child, []byte("{not json"))
	plantRow(t, f.db, f.users, u64(1), []byte("{not json"))
	fp := fingerprintIn(t, f.db, child)
	email, tags := indexStored(t, f.db, f.byEmail), indexStored(t, f.db, f.byTag)
	deleted, err := deleteDamaged(t, f.db, f.users, 1)
	if deleted {
		t.Error("DeleteDamaged reported a deletion")
	}
	wantCorruptIn(t, "DeleteDamaged", err, "notes", bolttable.CorruptRowValue, "", fp)
	if _, ok := storedRow(t, f.db, f.users, u64(1)); !ok {
		t.Error("the parent row was removed")
	}
	if !slices.EqualFunc(indexStored(t, f.db, f.byEmail), email, sameEntry) || !slices.EqualFunc(indexStored(t, f.db, f.byTag), tags, sameEntry) {
		t.Error("the refused call changed an index")
	}
	if flagged(t, f.db, f.count) {
		t.Error("the refused call set a drift flag")
	}
}

func TestDeleteDamagedRefusals(t *testing.T) {
	f := newFixture(t)
	other := newFixture(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		_, err := other.users.DeleteDamaged(tx, 1)
		return err
	}); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("DeleteDamaged of another schema's table = %v, want ErrMisuse", err)
	}
	var done *bolttable.Tx
	if err := update(t, f.db, func(tx *bolttable.Tx) error { done = tx; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := f.users.DeleteDamaged(done, 1); !errors.Is(err, bolttable.ErrTxDone) {
		t.Errorf("DeleteDamaged on an ended Tx = %v, want ErrTxDone", err)
	}
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		deleted, err := f.notes.DeleteDamaged(tx, nil)
		if deleted {
			t.Error("an empty key deleted a row")
		}
		return err
	}); err != nil {
		t.Errorf("DeleteDamaged of a key that holds no row = %v, want nil", err)
	}
}

// unparsableStore creates the fixture's store, seeded, with row 1 of
// app.users moved to a 7-byte key and a note under it, closed; it answers
// the path and the schema with the fixture's handles.
func unparsableStore(t *testing.T) (string, *bolttable.Schema, *fixture) {
	t.Helper()
	f := &fixture{}
	s := mustSchema(t, "app")
	declareFixture(t, f, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	f.db = db
	seedUsers(t, f)
	if err := update(t, db, func(tx *bolttable.Tx) error {
		v, _ := bolttable.StoredRow(tx.Read(), f.users, u64(1))
		if err := bolttable.DeleteRawRow(tx, f.users, u64(1)); err != nil {
			return err
		}
		return bolttable.PutRawRow(tx, f.users, u64(1)[:7], v)
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	f.db = nil
	return path, s, f
}

func lockedOptions(t *testing.T, path string) bolttable.Options {
	t.Helper()
	l, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Release() })
	o := storeOptions()
	o.Lock = l
	return o
}

func fileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDeleteUnparsableRows(t *testing.T) {
	t.Run("logs the deleted rows' subjects", func(t *testing.T) {
		path, s, _ := unparsableStore(t)
		var seen changes
		o := lockedOptions(t, path)
		o.OnCommit = seen.onCommit
		if _, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users"); err != nil {
			t.Fatal(err)
		}
		got := seen.all()
		if len(got) != 1 || len(got[0].Subjects) != 1 || string(got[0].Subjects[0]) != "u"+string(u64(1)[:7]) {
			t.Errorf("changes = %+v, want one naming the deleted row", got)
		}
	})
	t.Run("deletes and repairs", func(t *testing.T) {
		path, s, f := unparsableStore(t)
		o := lockedOptions(t, path)
		n, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users")
		if err != nil || n != 1 {
			t.Fatalf("DeleteUnparsableRows = %d, %v, want 1, nil", n, err)
		}
		db, err := bolttable.Open(t.Context(), path, s, o)
		if err != nil {
			t.Fatal(err)
		}
		f.db = db
		t.Cleanup(func() { closeDB(t, db) })
		if _, ok := storedRow(t, db, f.users, u64(1)[:7]); ok {
			t.Error("the unparsable row is still stored")
		}
		if got, want := indexStored(t, db, f.byEmail), []bolttable.StoredEntry{uniqueEntry("b@x", 2, "b")}; !slices.EqualFunc(got, want, sameEntry) {
			t.Errorf("by_email holds %x, want %x", got, want)
		}
		if got, want := indexStored(t, db, f.byTag), []bolttable.StoredEntry{tagEntry("t2", 2)}; !slices.EqualFunc(got, want, sameEntry) {
			t.Errorf("by_tag holds %x, want %x", got, want)
		}
		if _, ok := storedRow(t, db, f.notes, append(u64(1), 'x')); !ok {
			t.Error("a cascade child of the deleted row was removed")
		}
		for _, c := range []*bolttable.Counter[uint64, user]{f.count, f.tags} {
			if flagged(t, db, c) {
				t.Error("a recounted counter is flagged")
			}
		}
		if got := storedTotal(t, db, f.count); got != 2 {
			t.Errorf("stored count = %d, want the recount 2", got)
		}
		if got := storedTotal(t, db, f.tags); got != 1 {
			t.Errorf("stored tags = %d, want the recount 1", got)
		}
		mustPut(t, f, 4, user{Email: "a@x", Name: "d"})
		wantClean(t, db)
	})
	t.Run("another row does not decode", func(t *testing.T) {
		path, s, _ := unparsableStore(t)
		o := lockedOptions(t, path)
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			return tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket([]byte("r")).Put(u64(2), []byte("{not json"))
		})
		before := fileBytes(t, path)
		_, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users")
		ce, ok := errors.AsType[*bolttable.CorruptError](err)
		if !ok || ce.What != bolttable.CorruptRowValue || ce.Table != "users" {
			t.Errorf("err = %v, want the undecodable row's *CorruptError", err)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the refused step changed the file")
		}
	})
	t.Run("a nested bucket at an unparsable key", func(t *testing.T) {
		path, s, _ := unparsableStore(t)
		o := lockedOptions(t, path)
		key := []byte{9, 9, 9}
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			_, err := tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket([]byte("r")).CreateBucket(key)
			return err
		})
		before := fileBytes(t, path)
		_, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users")
		ce, ok := errors.AsType[*bolttable.CorruptError](err)
		if !ok || ce.What != bolttable.CorruptRowValue || ce.Namespace != "app" || ce.Table != "users" || ce.Key == "" ||
			!bytes.Equal(ce.Subject, append(bolttable.Subject("u"), key...)) {
			t.Errorf("err = %v, want the nested bucket's CorruptRowValue naming its key", err)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the refused step changed the file")
		}
	})
	t.Run("a clean table", func(t *testing.T) {
		path, s, _ := unparsableStore(t)
		o := lockedOptions(t, path)
		if n, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users"); err != nil || n != 1 {
			t.Fatalf("first step = %d, %v", n, err)
		}
		before := fileBytes(t, path)
		if n, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users"); err != nil || n != 0 {
			t.Errorf("DeleteUnparsableRows of a clean table = %d, %v, want 0, nil", n, err)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the step changed a clean table's file")
		}
	})
	t.Run("an intact row's entry with a damaged row key", func(t *testing.T) {
		path, s, f := unparsableStore(t)
		o := lockedOptions(t, path)
		if _, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users"); err != nil {
			t.Fatal(err)
		}
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			ib := tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket([]byte(bolttable.IndexBucketName(f.byTag)))
			if err := ib.Delete(tagEntry("t2", 2).Key); err != nil {
				return err
			}
			return ib.Put(bolttable.NonUniqueEntryKey([]byte("t2"), u64(2)[:7]), []byte{})
		})
		before := fileBytes(t, path)
		if n, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users"); err != nil || n != 0 {
			t.Errorf("DeleteUnparsableRows = %d, %v, want 0, nil", n, err)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the step wrote to a table holding no unparsable row")
		}
	})
	t.Run("refusals", func(t *testing.T) {
		path, s, _ := unparsableStore(t)
		before := fileBytes(t, path)
		if _, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, storeOptions(), "app.users"); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("no Lock = %v, want ErrMisuse", err)
		}
		o := lockedOptions(t, path)
		if _, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.nope"); !errors.Is(err, bolttable.ErrMisuse) || strings.Contains(err.Error(), "app.nope") {
			t.Errorf("an undeclared table = %v, want ErrMisuse that does not echo the name", err)
		}
		db, err := bolttable.Open(t.Context(), path, s, o)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.users"); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("a Lock that backs an open = %v, want ErrLocked", err)
		}
		closeDB(t, db)
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("a refused step changed the file")
		}
	})
}

func TestUnparsableRepairRefusesContractDifference(t *testing.T) {
	base := storedPair()
	path := createContract(t, base)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte("app")).Bucket([]byte("app.t")).Bucket([]byte("r")).Put([]byte{0, 0, 0, 0, 0, 0, 2}, []byte(`{"n":2}`))
	})
	l, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Release() }()
	changed := base.revised("app.t", "b")
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	n, err := bolttable.DeleteUnparsableRows(t.Context(), path, changed.schema(t), bolttable.Options{Name: "app", Lock: l}, "app.app.t")
	if n != 0 {
		t.Errorf("deleted %d rows, want 0", n)
	}
	if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "app.app.t") {
		t.Errorf("the repair = %v, want ErrUpgradeBlocked naming app.app.t", err)
	}
	sameTree(t, dir, before)
}

// emptiesSchema declares the table app.empties under emptyCodec, with
// the counter rows.
func emptiesSchema(t *testing.T) *bolttable.Schema {
	t.Helper()
	s, _, _ := declareEmpties(t)
	return s
}

func declareEmpties(t *testing.T) (*bolttable.Schema, *bolttable.Table[uint64, user], *bolttable.Counter[uint64, user]) {
	t.Helper()
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	tb := bolttable.Must(bolttable.DefineTable(ns, 'e', "empties", bolttable.Uint64Key{}, emptyCodec{}, bolttable.TableOptions{ID: "app.empties"}))
	c := defineCounter(t, tb, "rows", func(uint64, *user) (int64, error) { return 1, nil })
	return s, tb, c
}

// emptiesStore creates a store of emptiesSchema at path.
func emptiesStore(t *testing.T) (db *bolttable.DB, path string, tb *bolttable.Table[uint64, user], c *bolttable.Counter[uint64, user]) {
	t.Helper()
	s, tb, c := declareEmpties(t)
	path = filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db, path, tb, c
}

// emptiesUndecodable is the *CorruptError of app.empties' row k.
func emptiesUndecodable(t *testing.T, db *bolttable.DB, k uint64) bolttable.CorruptError {
	t.Helper()
	return bolttable.CorruptError{
		Namespace: "app", Table: "empties", Key: fingerprintIn(t, db, u64(k)), What: bolttable.CorruptRowValue,
		Subject: append(bolttable.Subject("e"), u64(k)...),
	}
}
