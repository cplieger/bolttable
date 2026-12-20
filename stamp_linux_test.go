package bolttable_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"math/rand/v2"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

func init() {
	poisonCases = append(poisonCases, poisonCase{name: "ErrNoOp from Stamp with no Op", want: wantIs(bolttable.ErrNoOp), fault: func(_ *testing.T, _ *poisonStore, tx *bolttable.Tx) error {
		_, err := tx.Stamp()
		return err
	}})
	laterMutations = append(laterMutations,
		laterMutation{name: "Stamp", call: func(_ *poisonStore, tx *bolttable.Tx) error {
			at, err := tx.Stamp()
			if !at.IsZero() {
				return errors.New("Stamp on a poisoned transaction answered a stamp")
			}
			return err
		}},
		laterMutation{name: "SetOp", call: func(_ *poisonStore, tx *bolttable.Tx) error {
			err := tx.SetOp(bolttable.Op{Now: time.Now()})
			if _, ok := tx.Op(); ok {
				return errors.New("SetOp on a poisoned transaction bound its Op")
			}
			return err
		}},
	)
	storedBytesCases = append(storedBytesCases, storedBytesCase{name: "a replaced stamp record holding marked bytes", run: markedStampRecord})
}

// stampMS is t as the stamp rule reads it: UTC, truncated to the
// millisecond.
func stampMS(t time.Time) time.Time { return time.UnixMilli(t.UnixMilli()).UTC() }

var stampBase = time.Date(2026, 12, 11, 12, 0, 0, 123456789, time.UTC)

// stampOnce commits one Update that binds now and stamps, and answers the
// stamp.
func stampOnce(t *testing.T, db *bolttable.DB, now time.Time) time.Time {
	t.Helper()
	var at time.Time
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if err := tx.SetOp(bolttable.Op{Now: now}); err != nil {
			return err
		}
		var err error
		at, err = tx.Stamp()
		return err
	}); err != nil {
		t.Fatalf("a stamping Update: %v", err)
	}
	return at
}

// stampRecord answers the stamp record db's file holds.
func stampRecord(t *testing.T, db *bolttable.DB) ([]byte, bool) {
	t.Helper()
	var b []byte
	var ok bool
	view(t, db, func(r *bolttable.ReadTx) { b, ok = bolttable.StampRecord(r) })
	return b, ok
}

func wantRecord(t *testing.T, db *bolttable.DB, want time.Time) {
	t.Helper()
	b, ok := stampRecord(t, db)
	if !ok || len(b) != 8 || int64(binary.BigEndian.Uint64(b)) != want.UnixMilli() {
		t.Errorf("stamp record = %x (present %v), want the 8-byte big-endian %d", b, ok, want.UnixMilli())
	}
}

func putRecord(t *testing.T, db *bolttable.DB, b []byte) {
	t.Helper()
	if err := update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutStampRecord(tx, b) }); err != nil {
		t.Fatal(err)
	}
}

func recordOf(ms int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(ms)) }

// reopen closes db and opens path again under schema s with o.
func reopen(t *testing.T, db *bolttable.DB, path string, s *bolttable.Schema, o bolttable.Options) *bolttable.DB {
	t.Helper()
	closeDB(t, db)
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, s, o) })
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db
}

func TestStampOnePerTransaction(t *testing.T) {
	f := newFixture(t)
	var first, second time.Time
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		if err := tx.SetOp(bolttable.Op{Now: stampBase.In(time.FixedZone("x", 3600))}); err != nil {
			return err
		}
		var err error
		if first, err = tx.Stamp(); err != nil {
			return err
		}
		second, err = tx.Stamp()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !first.Equal(stampMS(stampBase)) || first.Location() != time.UTC {
		t.Errorf("Stamp = %v, want %v in UTC", first, stampMS(stampBase))
	}
	if !second.Equal(first) {
		t.Errorf("a second Stamp = %v, want the first %v", second, first)
	}
	if next := stampOnce(t, f.db, stampBase); !next.After(first) {
		t.Errorf("the next commit's stamp %v is not above %v", next, first)
	}
}

func TestStampHeadBoundsCommittedStamps(t *testing.T) {
	f := newFixture(t)
	view(t, f.db, func(r *bolttable.ReadTx) {
		if head, ok, err := r.StampHead(); err != nil || ok || !head.IsZero() {
			t.Errorf("StampHead on a fresh file = %v, %v, %v; want zero, false, nil", head, ok, err)
		}
	})
	rng := rand.New(rand.NewPCG(1, 2))
	now := stampBase
	var key uint64
	stampRow := func(tx *bolttable.Tx, at time.Time) error {
		if err := tx.SetOp(bolttable.Op{Now: at}); err != nil {
			return err
		}
		s, err := tx.Stamp()
		if err != nil {
			return err
		}
		key++
		return f.users.Put(tx, key, &user{Name: strconv.FormatInt(s.UnixMilli(), 10)})
	}
	for i := range 40 {
		switch {
		case i == 20:
			now = now.Add(-time.Hour)
		case rng.IntN(3) == 0:
			var wg sync.WaitGroup
			var mu sync.Mutex
			for range 3 {
				wg.Go(func() {
					if err := f.db.Batch(t.Context(), func(tx *bolttable.Tx) error {
						mu.Lock()
						defer mu.Unlock()
						return stampRow(tx, now)
					}); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			continue
		}
		now = now.Add(time.Duration(rng.IntN(3)) * time.Millisecond)
		if err := update(t, f.db, func(tx *bolttable.Tx) error { return stampRow(tx, now) }); err != nil {
			t.Fatal(err)
		}
	}
	var head time.Time
	view(t, f.db, func(r *bolttable.ReadTx) {
		var ok bool
		var err error
		if head, ok, err = r.StampHead(); err != nil || !ok {
			t.Fatalf("StampHead = %v, %v, %v", head, ok, err)
		}
		for k := uint64(1); k <= key; k++ {
			b, found := bolttable.StoredRow(r, f.users, u64(k))
			var u user
			if !found || json.Unmarshal(b, &u) != nil {
				t.Fatalf("row %d is not stored", k)
			}
			ms, _ := strconv.ParseInt(u.Name, 10, 64)
			if ms > head.UnixMilli() {
				t.Errorf("row %d holds stamp %d above StampHead %d", k, ms, head.UnixMilli())
			}
		}
	})
	if later := stampOnce(t, f.db, stampBase.Add(-24*time.Hour)); !later.After(head) {
		t.Errorf("a later commit's stamp %v is not above StampHead %v", later, head)
	}
	putRecord(t, f.db, make([]byte, 7))
	view(t, f.db, func(r *bolttable.ReadTx) {
		_, _, err := r.StampHead()
		wantCorruptRecord(t, err)
	})
}

func wantCorruptRecord(t *testing.T, err error) {
	t.Helper()
	if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != bolttable.CorruptRecord || ce.Namespace != "bolttable" {
		t.Errorf("StampHead = %v, want a *CorruptError of namespace bolttable, CorruptRecord", err)
	}
}

func TestOpIsACopy(t *testing.T) {
	f := newFixture(t)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		if _, ok := tx.Op(); ok {
			t.Error("Op answered true before SetOp")
		}
		op := bolttable.Op{Now: stampBase, App: "a"}
		if err := tx.SetOp(op); err != nil {
			return err
		}
		op.Now, op.App = stampBase.Add(time.Hour), "b"
		got, ok := tx.Op()
		if !ok || !got.Now.Equal(stampBase) || got.App != "a" {
			t.Errorf("Op = %v, %v after the caller changed its value; want the bound Op", got, ok)
		}
		got.Now, got.App = stampBase.Add(2*time.Hour), "c"
		if again, _ := tx.Op(); !again.Now.Equal(stampBase) || again.App != "a" {
			t.Errorf("Op = %v after a returned Op was changed; want the bound Op", again)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStampSharedByBatchGroup(t *testing.T) {
	f := newFixture(t)
	last := stampOnce(t, f.db, stampBase)
	const members = 4
	defer bolttable.SetBatchBounds(members, time.Minute)()
	stamps := make([]time.Time, members)
	var wg sync.WaitGroup
	for i := range members {
		wg.Go(func() {
			if err := f.db.Batch(t.Context(), func(tx *bolttable.Tx) error {
				if err := tx.SetOp(bolttable.Op{Now: stampBase.Add(time.Duration(i+1) * time.Hour)}); err != nil {
					return err
				}
				var err error
				stamps[i], err = tx.Stamp()
				return err
			}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	shared := stamps[0]
	fromAMember := false
	for i, s := range stamps {
		if !s.Equal(shared) {
			t.Errorf("member %d stamped %v, want the group's one stamp %v", i, s, shared)
		}
		fromAMember = fromAMember || s.Equal(stampMS(stampBase.Add(time.Duration(i+1)*time.Hour)))
	}
	if !fromAMember || !shared.After(last) {
		t.Errorf("the group's stamp %v is not one member's Now above %v", shared, last)
	}
	wantRecord(t, f.db, shared)
	if next := stampOnce(t, f.db, stampBase); !next.Equal(shared.Add(time.Millisecond)) {
		t.Errorf("the next commit stamped %v, want %v", next, shared.Add(time.Millisecond))
	}
}

func TestStampRisesUnderBackwardsClock(t *testing.T) {
	f := newFixture(t)
	prev := stampOnce(t, f.db, stampBase)
	if !prev.Equal(stampMS(stampBase)) {
		t.Fatalf("the first stamp = %v, want %v", prev, stampMS(stampBase))
	}
	for i := 1; i <= 5; i++ {
		s := stampOnce(t, f.db, stampBase.Add(-time.Duration(i)*time.Hour))
		if !s.Equal(prev.Add(time.Millisecond)) {
			t.Errorf("commit %d under a clock stepped back stamped %v, want %v", i, s, prev.Add(time.Millisecond))
		}
		prev = s
	}
	wantRecord(t, f.db, prev)
}

func TestRolledBackStampIsNotKept(t *testing.T) {
	f := newFixture(t)
	last := stampOnce(t, f.db, stampBase)
	errOwn := errors.New("fails after stamping")
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		if err := tx.SetOp(bolttable.Op{Now: stampBase.Add(-time.Hour)}); err != nil {
			return err
		}
		if _, err := tx.Stamp(); err != nil {
			return err
		}
		return errOwn
	}); !errors.Is(err, errOwn) {
		t.Fatalf("Update = %v, want its own error", err)
	}
	wantRecord(t, f.db, last)
	if s := stampOnce(t, f.db, stampBase.Add(-time.Hour)); !s.Equal(last.Add(time.Millisecond)) {
		t.Errorf("the stamp after a rolled-back one = %v, want %v", s, last.Add(time.Millisecond))
	}
	last = last.Add(time.Millisecond)

	defer bolttable.SetBatchBounds(2, time.Minute)()
	var runs []time.Time
	var mu sync.Mutex
	failOnce := true
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := f.db.Batch(t.Context(), func(tx *bolttable.Tx) error {
			if err := tx.SetOp(bolttable.Op{Now: stampBase.Add(-time.Hour)}); err != nil {
				return err
			}
			s, err := tx.Stamp()
			mu.Lock()
			runs = append(runs, s)
			mu.Unlock()
			return err
		}); err != nil {
			t.Error(err)
		}
	})
	eventually(t, "the stamping member's join", func() bool { return bolttable.FormingMembers(f.db) == 1 })
	wg.Go(func() {
		_ = f.db.Batch(t.Context(), func(tx *bolttable.Tx) error {
			mu.Lock()
			defer mu.Unlock()
			if failOnce {
				failOnce = false
				return errOwn
			}
			return nil
		})
	})
	wg.Wait()
	if len(runs) < 2 {
		t.Fatalf("the stamping member ran %d times, want a rerun", len(runs))
	}
	for i, s := range runs {
		if !s.After(last) {
			t.Errorf("run %d stamped %v, not above the last committed %v", i, s, last)
		}
	}
	wantRecord(t, f.db, runs[len(runs)-1])
}

func TestStampWithoutOpIsErrNoOp(t *testing.T) {
	f := newFixture(t)
	for _, w := range writers {
		t.Run(w.name, func(t *testing.T) {
			var stampErr, held error
			err := w.w(t.Context(), f.db, func(tx *bolttable.Tx) error {
				_, stampErr = tx.Stamp()
				held = tx.Err()
				return nil
			})
			if !errors.Is(stampErr, bolttable.ErrNoOp) || held != stampErr { //nolint:errorlint // Tx.Err is the identical fault
				t.Errorf("Stamp = %v, Tx.Err = %v; want the ErrNoOp fault", stampErr, held)
			}
			if !errors.Is(err, bolttable.ErrNoOp) {
				t.Errorf("%s = %v, want ErrNoOp", w.name, err)
			}
			if _, ok := stampRecord(t, f.db); ok {
				t.Error("a stamp record was written")
			}
		})
	}
}

func TestSetOpRules(t *testing.T) {
	lower, upper := time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64-int64(time.Hour))
	f := newFixture(t)
	for _, bound := range []time.Time{lower, upper} {
		if err := update(t, f.db, func(tx *bolttable.Tx) error { return tx.SetOp(bolttable.Op{Now: bound}) }); err != nil {
			t.Errorf("SetOp at the bound %v = %v, want nil", bound, err)
		}
	}
	cases := []struct {
		misuse func(tx *bolttable.Tx) error
		name   string
		names  string // a word the refusal's text holds
	}{
		{name: "a second SetOp", misuse: func(tx *bolttable.Tx) error {
			if err := tx.SetOp(bolttable.Op{Now: stampBase}); err != nil {
				t.Fatal(err)
			}
			return tx.SetOp(bolttable.Op{Now: stampBase})
		}},
		{name: "a SetOp after a Put", misuse: func(tx *bolttable.Tx) error {
			if err := f.users.Put(tx, 1, &user{Name: "a"}); err != nil {
				t.Fatal(err)
			}
			return tx.SetOp(bolttable.Op{Now: stampBase})
		}},
		{name: "a zero Now", names: "zero Now", misuse: func(tx *bolttable.Tx) error { return tx.SetOp(bolttable.Op{}) }},
		{name: "a Now below the range", misuse: func(tx *bolttable.Tx) error {
			return tx.SetOp(bolttable.Op{Now: lower.Add(-time.Nanosecond)})
		}},
		{name: "a Now above the range", misuse: func(tx *bolttable.Tx) error {
			return tx.SetOp(bolttable.Op{Now: upper.Add(time.Nanosecond)})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := servedID(t, f.db)
			var misuse, held error
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				misuse = c.misuse(tx)
				held = tx.Err()
				return nil
			})
			if !errors.Is(misuse, bolttable.ErrMisuse) || held != misuse { //nolint:errorlint // Tx.Err is the identical fault
				t.Errorf("SetOp = %v, Tx.Err = %v; want the ErrMisuse fault", misuse, held)
			}
			if misuse != nil && !strings.Contains(misuse.Error(), c.names) {
				t.Errorf("SetOp = %v, want its text to name %q", misuse, c.names)
			}
			if !errors.Is(err, bolttable.ErrMisuse) || servedID(t, f.db) != before {
				t.Errorf("Update = %v; want ErrMisuse with nothing committed", err)
			}
		})
	}
}

func TestBatchRerunHasNoOp(t *testing.T) {
	f := newFixture(t)
	defer bolttable.SetBatchBounds(2, time.Minute)()
	errOnce := errors.New("fails once")
	var mu sync.Mutex
	var bound []bool
	failOnce := true
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := f.db.Batch(t.Context(), func(tx *bolttable.Tx) error {
			_, ok := tx.Op()
			mu.Lock()
			bound = append(bound, ok)
			mu.Unlock()
			if err := tx.SetOp(bolttable.Op{Now: stampBase}); err != nil {
				return err
			}
			if op, ok := tx.Op(); !ok || !op.Now.Equal(stampBase) {
				t.Errorf("Op after SetOp = %v, %v", op, ok)
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
	eventually(t, "the member's join", func() bool { return bolttable.FormingMembers(f.db) == 1 })
	wg.Go(func() {
		_ = f.db.Batch(t.Context(), func(*bolttable.Tx) error {
			mu.Lock()
			defer mu.Unlock()
			if failOnce {
				failOnce = false
				return errOnce
			}
			return nil
		})
	})
	wg.Wait()
	if len(bound) < 2 {
		t.Fatalf("the member ran %d times, want a rerun", len(bound))
	}
	for i, ok := range bound {
		if ok {
			t.Errorf("run %d saw an Op bound before its fn bound one", i)
		}
	}
}

// stampStore creates a fixture, writes b as its stamp record and reopens
// it under logger, answering the reopened store.
func stampStore(t *testing.T, b []byte, logger *slog.Logger) (*fixture, *bolttable.DB) {
	t.Helper()
	f := &fixture{}
	s := mustSchema(t, "app")
	declareFixture(t, f, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	f.path = filepath.Join(t.TempDir(), "x.db")
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), f.path, s, storeOptions(), nil) })
	if err != nil {
		t.Fatal(err)
	}
	putRecord(t, db, b)
	o := storeOptions()
	o.Logger = logger
	f.db = reopen(t, db, f.path, s, o)
	return f, f.db
}

func TestStampRecordLayout(t *testing.T) {
	f := newFixture(t)
	s := stampOnce(t, f.db, stampBase)
	wantRecord(t, f.db, s)

	t.Run("a stamp in Create's init", func(t *testing.T) {
		s := mustSchema(t, "app")
		users := usersTable(t, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
		var born time.Time
		db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), s, storeOptions(), func(tx *bolttable.Tx) error {
			if err := tx.SetOp(bolttable.Op{Now: stampBase}); err != nil {
				return err
			}
			var err error
			if born, err = tx.Stamp(); err != nil {
				return err
			}
			return users.Put(tx, 1, &user{Name: "born"})
		})
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		wantRecord(t, db, born)
	})

	g, db := stampStore(t, make([]byte, 7), slog.New(slog.DiscardHandler))
	view(t, db, func(r *bolttable.ReadTx) {
		_, _, err := r.StampHead()
		wantCorruptRecord(t, err)
	})
	if err := update(t, db, func(tx *bolttable.Tx) error { return g.users.Put(tx, 1, &user{Name: "unstamped"}) }); err != nil {
		t.Errorf("an unstamped Put over a 7-byte record = %v", err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if _, ok := bolttable.StoredRow(r, g.users, u64(1)); !ok {
			t.Error("the unstamped Put's row is not stored")
		}
	})
	if got := stampOnce(t, db, stampBase); !got.Equal(stampMS(stampBase)) {
		t.Errorf("Stamp over a 7-byte record = %v, want %v", got, stampMS(stampBase))
	}

	_, top := stampStore(t, recordOf(math.MaxInt64), slog.New(slog.DiscardHandler))
	var stampErr, held error
	err := update(t, top, func(tx *bolttable.Tx) error {
		if err := tx.SetOp(bolttable.Op{Now: stampBase}); err != nil {
			return err
		}
		_, stampErr = tx.Stamp()
		held = tx.Err()
		return nil
	})
	if !errors.Is(stampErr, bolttable.ErrSequenceExhausted) || held != stampErr || !errors.Is(err, bolttable.ErrSequenceExhausted) { //nolint:errorlint // Tx.Err is the identical fault
		t.Errorf("Stamp over a record at MaxInt64 = %v (Tx.Err %v, Update %v), want the ErrSequenceExhausted fault", stampErr, held, err)
	}
	if c, ok := bolttable.OutageClass(err); !ok || c != bolttable.ClassUnwritable {
		t.Errorf("OutageClass = %v, %v; want unwritable", c, ok)
	}

	_, below := stampStore(t, recordOf(math.MaxInt64-1), slog.New(slog.DiscardHandler))
	if got := stampOnce(t, below, stampBase); got.UnixMilli() != math.MaxInt64 {
		t.Errorf("Stamp over a record one below the top = %d, want %d", got.UnixMilli(), int64(math.MaxInt64))
	}
}

func TestDamagedStampRecordReplaced(t *testing.T) {
	rec, logger := newRecorder()
	_, db := stampStore(t, make([]byte, 7), logger)
	replaced := 0
	for _, r := range rec.all() {
		if r.Message == "bolttable.stamp.record_replaced" {
			replaced++
			if r.Level != slog.LevelWarn {
				t.Errorf("record_replaced at level %v, want warn", r.Level)
			}
		}
	}
	if replaced != 1 {
		t.Errorf("the writable open logged %d record_replaced lines, want 1", replaced)
	}
	earlier := stampBase.Add(-48 * time.Hour)
	if got := stampOnce(t, db, earlier); !got.Equal(stampMS(earlier)) {
		t.Errorf("the first Stamp = %v, want trunc_ms(Now) %v", got, stampMS(earlier))
	}
	wantRecord(t, db, stampMS(earlier))
	view(t, db, func(r *bolttable.ReadTx) {
		if head, ok, err := r.StampHead(); err != nil || !ok || !head.Equal(stampMS(earlier)) {
			t.Errorf("StampHead after the stamped commit = %v, %v, %v", head, ok, err)
		}
	})

	g, damaged := stampStore(t, make([]byte, 7), slog.New(slog.DiscardHandler))
	closeDB(t, damaged)
	before := snapshot(t, filepath.Dir(g.path))
	roRec, roLogger := newRecorder()
	ro, err := bolttable.OpenReadOnly(t.Context(), g.path, readSchema(t), bolttable.ReadOptions{Logger: roLogger})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := ro.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, _, err := r.StampHead()
			wantCorruptRecord(t, err)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ro.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	sameTree(t, filepath.Dir(g.path), before)
	for _, r := range roRec.all() {
		if r.Message == "bolttable.stamp.record_replaced" {
			t.Error("a read-only open logged record_replaced")
		}
	}
}

func TestRefusedOpenLogsNoStampReplacement(t *testing.T) {
	stored := storedPair().kind("app", true)
	path := createContract(t, stored)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket(bolttable.LibraryBucket).Put([]byte("stamp"), make([]byte, 7))
	})
	refusing := storedPair().kind("app", false).with("app.t", func(d *ctable) { d.rev = "b" })
	for _, arm := range []struct {
		name    string
		c       contract
		refused bool
	}{{"refused", refusing, true}, {"served", stored, false}} {
		rec, logger := newRecorder()
		db, err := bolttable.Open(t.Context(), path, arm.c.schema(t), bolttable.Options{Name: "app", Logger: logger})
		if db != nil {
			closeDB(t, db)
		}
		_, contract := errors.AsType[*bolttable.ContractError](err)
		if handle := db != nil; handle == arm.refused || (err == nil) == arm.refused || contract != arm.refused {
			t.Fatalf("the %s open: a handle %v, error %v", arm.name, handle, err)
		}
		lines := 0
		for _, r := range rec.all() {
			if r.Message == "bolttable.stamp.record_replaced" {
				lines++
			}
		}
		if want := map[bool]int{true: 0, false: 1}[arm.refused]; lines != want {
			t.Errorf("the %s open logged %d record_replaced lines, want %d", arm.name, lines, want)
		}
	}
}

// readSchema is a fresh schema declaring the fixture's tables.
func readSchema(t *testing.T) *bolttable.Schema {
	t.Helper()
	s := mustSchema(t, "app")
	declareFixture(t, &fixture{}, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	return s
}

// markedStampRecord reopens a store whose stamp record is the marker,
// which is not 8 bytes, so the open logs its replacement.
func markedStampRecord(t *testing.T, marker string, logger *slog.Logger) error {
	_, db := stampStore(t, []byte(marker), logger)
	return returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, _, err := r.StampHead()
			return err
		})
	})
}

func TestLabelReachesHolders(t *testing.T) {
	f := newFixture(t)
	long := make([]byte, 100)
	for i := range long {
		long[i] = 'a' + byte(i%26)
	}
	runeCut := string(long[:62]) + "€tail"
	for _, c := range []struct{ label, want string }{
		{"sync", "sync"},
		{string(long), string(long[:64])},
		{runeCut, string(long[:62])},
	} {
		var held []string
		ctx := bolttable.WithLabel(t.Context(), c.label)
		if err := f.db.Update(ctx, func(*bolttable.Tx) error {
			held = bolttable.HolderLabels(f.db)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(held) != 1 || held[0] != c.want {
			t.Errorf("label %q: the registry holds %q, want [%q]", c.label, held, c.want)
		}
		if err := f.db.View(ctx, func(*bolttable.ReadTx) error {
			held = bolttable.HolderLabels(f.db)
			return nil
		}); err != nil || len(held) != 1 || held[0] != c.want {
			t.Errorf("label %q in a View: the registry holds %q (%v), want [%q]", c.label, held, err, c.want)
		}
	}
	rec, logger := newRecorder()
	o := storeOptions()
	o.Logger = logger
	g := fixtureWith(t, o)
	defer bolttable.SetBatchBounds(1, time.Minute)()
	panicked := false
	func() {
		defer func() { panicked = recover() != nil }()
		_ = g.db.Batch(bolttable.WithLabel(context.Background(), "sync"), func(*bolttable.Tx) error { panic("member panic") })
	}()
	if !panicked {
		t.Fatal("the member's solo run did not panic")
	}
	found := false
	for _, r := range rec.all() {
		if r.Message == "bolttable.callback.panicked" {
			found = true
			if a := attrs(r); a["label"].String() != "sync" {
				t.Errorf("the member's panic line has label %q, want sync", a["label"].String())
			}
		}
	}
	if !found {
		t.Error("no callback.panicked line for the member's group-run panic")
	}
}
