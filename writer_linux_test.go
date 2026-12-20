package bolttable_test

import (
	"context"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// A write a test runs through one of the DB's writers.
type write func(ctx context.Context, db *bolttable.DB, fn func(*bolttable.Tx) error) error

func viaUpdate(ctx context.Context, db *bolttable.DB, fn func(*bolttable.Tx) error) error {
	return db.Update(ctx, fn)
}

func viaBatch(ctx context.Context, db *bolttable.DB, fn func(*bolttable.Tx) error) error {
	return db.Batch(ctx, fn)
}

var writers = []struct {
	name string
	w    write
}{{"Update", viaUpdate}, {"Batch", viaBatch}}

// put writes key through tx as one engine write.
func put(tx *bolttable.Tx, key string) error {
	return bolttable.TxPut(tx, []byte(key), []byte("v"))
}

// stored reports whether key is in the store.
func stored(t *testing.T, db *bolttable.DB, key string) bool {
	t.Helper()
	var ok bool
	if err := returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, ok = bolttable.TxGet(r, []byte(key))
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return ok
}

// servedID answers the engine transaction ID a read of db serves.
func servedID(t *testing.T, db *bolttable.DB) int {
	t.Helper()
	var id int
	if err := returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error {
			id = bolttable.ReadTxID(r)
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

// goBatch runs a Batch call on its own goroutine and answers its channel.
func goBatch(ctx context.Context, db *bolttable.DB, fn func(*bolttable.Tx) error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- db.Batch(ctx, fn) }()
	return ch
}

// joinInOrder starts each fn as a Batch call once the one before it has
// joined the forming group, and answers their channels in join order.
func joinInOrder(t *testing.T, db *bolttable.DB, ctxs []context.Context, fns ...func(*bolttable.Tx) error) []<-chan error {
	t.Helper()
	var out []<-chan error
	for i, fn := range fns {
		ctx := t.Context()
		if ctxs != nil && ctxs[i] != nil {
			ctx = ctxs[i]
		}
		forming := func() int {
			return returns(t, "the forming group's count", func() int { return bolttable.FormingMembers(db) })
		}
		before := forming()
		out = append(out, goBatch(ctx, db, fn))
		eventually(t, "the call joining the group", func() bool { return forming() != before })
	}
	return out
}

// holdWriter starts a write through w that holds the writer until release
// is called, and returns once it holds it. A cleanup releases it before
// db's own, so a failing test never leaves the writer parked.
func holdWriter(t *testing.T, db *bolttable.DB, w write) (release func()) {
	t.Helper()
	held, stop, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- w(t.Context(), db, func(*bolttable.Tx) error {
			close(held)
			<-stop
			return nil
		})
	}()
	var once sync.Once
	release = func() {
		once.Do(func() {
			close(stop)
			if err := await(t, done, "the held writer's answer"); err != nil {
				t.Errorf("held writer: %v", err)
			}
		})
	}
	t.Cleanup(release)
	await(t, held, "the held writer")
	return release
}

func TestWritersLeaveTheQueueWhenTheirContextEnds(t *testing.T) {
	for _, hold := range writers {
		for _, queued := range writers {
			t.Run(queued.name+"_behind_"+hold.name, func(t *testing.T) {
				db := openStore(t, newStore(t))
				release := holdWriter(t, db, hold.w)
				var ran atomic.Bool
				err := expired(t, func(ctx context.Context) error {
					return queued.w(ctx, db, func(tx *bolttable.Tx) error {
						ran.Store(true)
						return put(tx, "late")
					})
				})
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("queued write = %v, want context.DeadlineExceeded", err)
				}
				release()
				if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "next") }); err != nil {
					t.Fatal(err)
				}
				if ran.Load() || stored(t, db, "late") {
					t.Errorf("a write that gave up while queued ran (%v) or stored its key", ran.Load())
				}
			})
		}
	}
}

func TestUpdateContextDoneBeforeCommitRollsBack(t *testing.T) {
	db := openStore(t, newStore(t))
	before := servedID(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	err := db.Update(ctx, func(tx *bolttable.Tx) error {
		if err := put(tx, "x"); err != nil {
			return err
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Update = %v, want context.Canceled", err)
	}
	if stored(t, db, "x") || servedID(t, db) != before {
		t.Error("the cancelled Update committed")
	}
}

func TestBatchContextDoneBeforeCommitRollsBackOnlyItsCall(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	db := openStore(t, newStore(t))
	ctx, cancel := context.WithCancel(t.Context())
	got := joinInOrder(t, db, []context.Context{ctx, nil},
		func(tx *bolttable.Tx) error {
			if err := put(tx, "a"); err != nil {
				return err
			}
			cancel()
			return nil
		},
		func(tx *bolttable.Tx) error { return put(tx, "b") },
	)
	if err := await(t, got[0], "the cancelled member"); !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled member = %v, want context.Canceled", err)
	}
	if err := await(t, got[1], "its sibling"); err != nil {
		t.Errorf("sibling = %v, want nil", err)
	}
	if stored(t, db, "a") || !stored(t, db, "b") {
		t.Errorf("stored a %v, b %v; want only b", stored(t, db, "a"), stored(t, db, "b"))
	}
}

func TestBatchCallLeavesItsGroupWhenItsContextEnds(t *testing.T) {
	// The group runs when it holds three calls or after an hour, so the
	// member's answer cannot come from its group running.
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	db := openStore(t, newStore(t))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var ran atomic.Bool
	ids := make([]int, 4)
	sibling := func(i int) func(*bolttable.Tx) error {
		return func(tx *bolttable.Tx) error { ids[i] = bolttable.TxID(tx); return put(tx, string(rune('a'+i))) }
	}
	got := joinInOrder(t, db, []context.Context{ctx, nil},
		func(tx *bolttable.Tx) error { ran.Store(true); return put(tx, "a") },
		sibling(1),
	)
	cancel()
	if err := await(t, got[0], "the member whose context ended"); !errors.Is(err, context.Canceled) {
		t.Errorf("member = %v, want context.Canceled", err)
	}
	if n := bolttable.FormingMembers(db); n != 1 {
		t.Errorf("%d members in the forming group after the member answered, want its one sibling", n)
	}
	got = append(got, joinInOrder(t, db, nil, sibling(2), sibling(3))...)
	for i, ch := range got[1:] {
		if err := await(t, ch, "a sibling"); err != nil {
			t.Errorf("sibling %d = %v, want nil", i+1, err)
		}
	}
	if ran.Load() || stored(t, db, "a") {
		t.Error("the member that left its group ran or stored its key")
	}
	if !stored(t, db, "b") || !stored(t, db, "c") || !stored(t, db, "d") || ids[1] != ids[2] || ids[2] != ids[3] {
		t.Errorf("siblings stored b %v, c %v, d %v in transactions %v; want all three in one", stored(t, db, "b"), stored(t, db, "c"), stored(t, db, "d"), ids[1:])
	}
}

func TestBatchGroupBounds(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		if size, delay := bolttable.BatchBounds(); size != 1000 || delay != 10*time.Millisecond {
			t.Errorf("bounds = %d calls, %v; want 1000 calls, 10ms", size, delay)
		}
	})
	t.Run("a full group runs at once", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		db := openStore(t, newStore(t))
		ids := runGroup(t, db, 3)
		if ids[0] != ids[1] || ids[1] != ids[2] {
			t.Errorf("transaction IDs %v, want one", ids)
		}
	})
	// The bubbles' clocks move only while every goroutine in them is
	// durably blocked, so a call's enrollment never outlasts a delay.
	t.Run("fewer calls run after the delay", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, 100*time.Millisecond))
		bubble(t, func(t *testing.T) {
			db := openStore(t, newStore(t))
			start := time.Now()
			ids := runGroup(t, db, 2)
			if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
				t.Errorf("two calls ran after %v of the bubble's clock, want the delay of 100ms", elapsed)
			}
			if ids[0] != ids[1] {
				t.Errorf("transaction IDs %v, want one", ids)
			}
		})
	})
	t.Run("a call arriving at a full group starts the next", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, 200*time.Millisecond))
		bubble(t, func(t *testing.T) {
			db := openStore(t, newStore(t))
			release := holdWriter(t, db, viaUpdate)
			ids := make([]int, 3)
			record := func(i int) func(*bolttable.Tx) error {
				return func(tx *bolttable.Tx) error { ids[i] = bolttable.TxID(tx); return put(tx, string(rune('a'+i))) }
			}
			forming := func(what string, want int) {
				t.Helper()
				synctest.Wait()
				if n := bolttable.FormingMembers(db); n != want {
					t.Fatalf("%d forming members after %s, want %d", n, what, want)
				}
			}
			first := goBatch(t.Context(), db, record(0))
			forming("the first call", 1)
			second := goBatch(t.Context(), db, record(1))
			forming("the second call filled the group", 0)
			third := goBatch(t.Context(), db, record(2))
			forming("the third call", 1)
			release()
			for _, ch := range []<-chan error{first, second, third} {
				if err := await(t, ch, "a Batch call"); err != nil {
					t.Error(err)
				}
			}
			if slices.Contains(ids, 0) || ids[0] != ids[1] || ids[2] == ids[0] {
				t.Errorf("transaction IDs %v, want the first two in one and the third in another", ids)
			}
		})
	})
	t.Run("a group filled as its timer fires has one runner", func(t *testing.T) {
		const delay = time.Millisecond
		t.Cleanup(bolttable.SetBatchBounds(2, delay))
		var runners, begins atomic.Int64
		t.Cleanup(bolttable.SetRunnerHook(func() { runners.Add(1) }))
		t.Cleanup(bolttable.SetTxIDRecorder(func(int) { begins.Add(1) }))
		db := openStore(t, newStore(t))
		for i := range 1000 {
			runners.Store(0)
			begins.Store(0)
			var mu sync.Mutex
			ids, runs := map[int]bool{}, 0
			fn := func(tx *bolttable.Tx) error {
				mu.Lock()
				ids[bolttable.TxID(tx)] = true
				runs++
				mu.Unlock()
				return put(tx, "k")
			}
			a := goBatch(t.Context(), db, fn)
			time.Sleep(delay) // the second call meets the group's timer
			b := goBatch(t.Context(), db, fn)
			if err := errors.Join(await(t, a, "the first call"), await(t, b, "the second call")); err != nil {
				t.Fatal(err)
			}
			if n, begun := runners.Load(), begins.Load(); runs != 2 || int(n) != len(ids) || begun != n {
				t.Fatalf("iteration %d: %d runs, %d runners, %d engine transactions begun, %d IDs; want 2 runs and one transaction per runner",
					i, runs, n, begun, len(ids))
			}
		}
	})
}

// runGroup runs n Batch calls at once, each writing its own key, and
// answers the engine transaction ID each ran in.
func runGroup(t *testing.T, db *bolttable.DB, n int) []int {
	t.Helper()
	ids := make([]int, n)
	var chs []<-chan error
	for i := range n {
		chs = append(chs, goBatch(t.Context(), db, func(tx *bolttable.Tx) error {
			ids[i] = bolttable.TxID(tx)
			return put(tx, string(rune('a'+i)))
		}))
	}
	for _, ch := range chs {
		if err := await(t, ch, "a Batch call"); err != nil {
			t.Fatal(err)
		}
	}
	if slices.Contains(ids, 0) {
		t.Fatalf("transaction IDs %v: a call ran in no transaction", ids)
	}
	return ids
}

// syncSeam is the sync-counting seam: the engine Commit calls, how many
// returned nil, and how many grew the data file. Under the options
// TestEngineOptionsAreDurable pins (NoSync, NoGrowSync and NoFreelistSync
// false), bbolt v1.5.1 syncs a fixed number of times per Commit: the data
// and freelist pages and the meta page through fdatasync (bolt_linux.go:9,
// called from tx.go:568 and tx.go:615), and the new length once per
// growth (db.go:1248). So Commit calls and growths count the syncs.
type syncSeam struct {
	mu                         sync.Mutex
	commits, returned, growths int
}

func (s *syncSeam) counts() (commits, returned, growths int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commits, s.returned, s.growths
}

// countSyncs installs the seam over path's data file until the test ends.
func countSyncs(t *testing.T, path string) *syncSeam {
	t.Helper()
	s := &syncSeam{}
	length := func() int64 {
		fi, err := os.Stat(path)
		if err != nil {
			t.Error(err)
			return 0
		}
		return fi.Size()
	}
	t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
		before := length()
		err := commit()
		grew := length() != before
		s.mu.Lock()
		defer s.mu.Unlock()
		s.commits++
		if err == nil {
			s.returned++
		}
		if grew {
			s.growths++
		}
		return err
	}))
	return s
}

func TestBatchGroupSharesOneTransaction(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	path := newStore(t)
	syncs := countSyncs(t, path)
	db := openStore(t, path)
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// bbolt grows the file in 16 MiB steps, so only a value past the
	// file's length is sure to grow it.
	for _, c := range []struct {
		name   string
		value  int
		growth int
	}{{"in place", 1, 0}, {"growing the file", int(fi.Size()), 1}} {
		t.Run(c.name, func(t *testing.T) {
			commits, _, growths := syncs.counts()
			ids := make([]int, 3)
			var fns []func(*bolttable.Tx) error
			for i := range 3 {
				fns = append(fns, func(tx *bolttable.Tx) error {
					ids[i] = bolttable.TxID(tx)
					return bolttable.TxPut(tx, []byte(c.name+string(rune('a'+i))), make([]byte, c.value))
				})
			}
			for _, ch := range joinInOrder(t, db, nil, fns...) {
				if err := await(t, ch, "a member"); err != nil {
					t.Fatal(err)
				}
			}
			if ids[0] != ids[1] || ids[1] != ids[2] {
				t.Errorf("members report transaction IDs %v, want one", ids)
			}
			n, returned, g := syncs.counts()
			if n-commits != 1 || returned != n {
				t.Errorf("%d engine Commit calls for the group (%d returned nil of %d), want 1", n-commits, returned, n)
			}
			if g-growths != c.growth {
				t.Errorf("%d growths for the group, want %d", g-growths, c.growth)
			}
			for i := range 3 {
				if !stored(t, db, c.name+string(rune('a'+i))) {
					t.Errorf("member %d's key not stored", i)
				}
			}
		})
	}
}

func TestUnchangedWriteCommitsNothing(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	path := newStore(t)
	syncs := countSyncs(t, path)
	db := openStore(t, path)
	before := servedID(t, db)
	length, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(*bolttable.Tx) error { return nil }); err != nil {
		t.Errorf("an Update that wrote nothing = %v, want nil", err)
	}
	for i, ch := range joinInOrder(t, db, nil, noWrite, noWrite, noWrite) {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d of a group that wrote nothing = %v, want nil", i, err)
		}
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if n, _, _ := syncs.counts(); n != 0 || servedID(t, db) != before || after.Size() != length.Size() {
		t.Errorf("%d engine Commit calls, transaction ID %d, length %d; want none, %d and %d",
			n, servedID(t, db), after.Size(), before, length.Size())
	}
	got := joinInOrder(t, db, nil, noWrite, func(tx *bolttable.Tx) error { return put(tx, "x") }, noWrite)
	for i, ch := range got {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v, want nil", i, err)
		}
	}
	if n, _, _ := syncs.counts(); n != 1 || servedID(t, db) != before+1 {
		t.Errorf("a group with one write: %d engine Commit calls and transaction ID %d, want 1 and %d", n, servedID(t, db), before+1)
	}
	f := newFixture(t)
	row := user{Email: "a@x", Name: "a"}
	mustPut(t, f, 1, row)
	fsyncs := countSyncs(t, f.path)
	idBefore := servedID(t, f.db)
	same := func(tx *bolttable.Tx) error { r := row; return f.users.Put(tx, 1, &r) }
	if err := f.db.Update(t.Context(), same); err != nil {
		t.Errorf("an Update of a byte-identical Put = %v, want nil", err)
	}
	for i, ch := range joinInOrder(t, f.db, nil, same, same, same) {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d of a group of byte-identical Puts = %v, want nil", i, err)
		}
	}
	if n, _, _ := fsyncs.counts(); n != 0 || servedID(t, f.db) != idBefore {
		t.Errorf("byte-identical Puts: %d engine Commit calls and transaction ID %d, want none and %d", n, servedID(t, f.db), idBefore)
	}
	t.Run("AfterCommit functions run in commit order", func(t *testing.T) {
		var got events
		var seen changes
		o := storeOptions()
		o.OnCommit = seen.onCommit
		db := fixtureWith(t, o).db
		after := func(name string) func(*bolttable.Tx) error {
			return func(tx *bolttable.Tx) error {
				return tx.AfterCommit(func(context.Context) { got.add("%s", name) })
			}
		}
		if err := db.Update(t.Context(), after("update")); err != nil {
			t.Fatal(err)
		}
		for _, ch := range joinInOrder(t, db, nil, after("m0"), after("m1"), after("m2")) {
			if err := await(t, ch, "a member"); err != nil {
				t.Fatal(err)
			}
		}
		if g := got.all(); !slices.Equal(g, []string{"update", "m0", "m1", "m2"}) || len(seen.all()) != 0 {
			t.Errorf("ran %q with %d changes, want each once in commit order and no change", g, len(seen.all()))
		}
		view(t, db, func(r *bolttable.ReadTx) {
			if head, _, revs, err := bolttable.LogRevisions(r); err != nil || head != 0 || len(revs) != 0 {
				t.Errorf("head %d, log %v (%v), want nothing reserved", head, revs, err)
			}
		})
	})
}

func noWrite(*bolttable.Tx) error { return nil }

func TestPanicInUpdateRollsBack(t *testing.T) {
	db := openStore(t, newStore(t))
	before := servedID(t, db)
	func() {
		defer func() {
			if v := recover(); v != "boom" {
				t.Errorf("recovered %v, want the fn's panic", v)
			}
		}()
		_ = db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := put(tx, "x"); err != nil {
				return err
			}
			panic("boom")
		})
		t.Error("the panic did not reach the caller")
	}()
	if stored(t, db, "x") || servedID(t, db) != before {
		t.Error("the panicking Update committed")
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "y") }); err != nil || !stored(t, db, "y") {
		t.Errorf("the next Update = %v, want it admitted and committed", err)
	}
	if n := bolttable.CallsInFlight(db); n != 0 {
		t.Errorf("%d calls in flight, want 0", n)
	}
}

// callerName answers the name of the function that calls it.
func callerName() string {
	pc, _, _, _ := runtime.Caller(1)
	return runtime.FuncForPC(pc).Name()
}

func TestGoexitInGroupAndCallback(t *testing.T) {
	t.Run("group member", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		db := openStore(t, newStore(t))
		var leaverRuns atomic.Int64
		var leaver string
		got := joinInOrder(t, db, nil,
			func(tx *bolttable.Tx) error { return put(tx, "a") },
			func(tx *bolttable.Tx) error {
				leaverRuns.Add(1)
				leaver = callerName()
				if err := put(tx, "b"); err != nil {
					return err
				}
				runtime.Goexit()
				return nil
			},
			func(tx *bolttable.Tx) error { return put(tx, "c") },
		)
		err := await(t, got[1], "the member that called Goexit")
		pe, ok := errors.AsType[*bolttable.PanicError](err)
		if !ok || pe.Value != (bolttable.Goexit{}) {
			t.Fatalf("the leaving member = %v, want a *PanicError with Value Goexit{}", err)
		}
		if first, _, _ := strings.Cut(pe.Trace, "\n"); !strings.HasPrefix(first, leaver+" ") {
			t.Errorf("Trace's first frame %q, want the function that called Goexit (%s)", first, leaver)
		}
		for _, i := range []int{0, 2} {
			if err := await(t, got[i], "a sibling"); err != nil {
				t.Errorf("sibling %d = %v, want nil", i, err)
			}
		}
		if n := leaverRuns.Load(); n != 1 {
			t.Errorf("the leaving member's fn ran %d times, want once (no solo run)", n)
		}
		if !stored(t, db, "a") || stored(t, db, "b") || !stored(t, db, "c") {
			t.Errorf("stored a %v, b %v, c %v; want the siblings' keys only", stored(t, db, "a"), stored(t, db, "b"), stored(t, db, "c"))
		}
		wantWriterFree(t, db)
	})
	t.Run("a group's first AfterCommit", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		var got panics
		var seen changes
		o := storeOptions()
		o.OnCallbackPanic = got.report
		o.OnCommit = seen.onCommit
		db, users := callbackStore(t, o)
		var leaver string
		var rest atomic.Int64
		chs := joinInOrder(t, db, nil,
			afterCommit(users, 1, func(context.Context) {
				leaver = callerName()
				runtime.Goexit()
			}),
			afterCommit(users, 2, func(context.Context) { rest.Add(1) }),
			afterCommit(users, 3, func(context.Context) { rest.Add(1) }),
		)
		for i, ch := range chs {
			if err := await(t, ch, "a member"); err != nil {
				t.Errorf("member %d = %v, want nil", i, err)
			}
		}
		if rest.Load() != 2 {
			t.Errorf("%d of the delivery's later callbacks ran, want 2", rest.Load())
		}
		ps := got.all()
		if len(ps) != 1 || ps[0].Hook != bolttable.HookAfterCommit || ps[0].Panic == nil || ps[0].Panic.Value != (bolttable.Goexit{}) {
			t.Fatalf("reports = %+v, want one AfterCommit report with Value Goexit{}", ps)
		}
		if first, _, _ := strings.Cut(ps[0].Panic.Trace, "\n"); !strings.HasPrefix(first, leaver+" ") {
			t.Errorf("Trace's first frame %q, want the AfterCommit function (%s)", first, leaver)
		}
		if err := db.Update(t.Context(), putRow(users, 4, 4)); err != nil {
			t.Fatal(err)
		}
		if revs := seen.revs(); !slices.Equal(revs, []uint64{1, 2, 3, 4}) {
			t.Errorf("OnCommit received %v, want the next commit's delivery too", revs)
		}
		wantWriterFree(t, db)
		eventually(t, "the holder registry emptying", func() bool { return bolttable.CallsInFlight(db) == 0 })
	})
	t.Run("Update", func(t *testing.T) {
		db := openStore(t, newStore(t))
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = db.Update(t.Context(), func(tx *bolttable.Tx) error {
				if err := put(tx, "x"); err != nil {
					return err
				}
				runtime.Goexit()
				return nil
			})
			t.Error("Update returned to a goroutine that called Goexit")
		}()
		await(t, done, "the leaving goroutine's end")
		if stored(t, db, "x") {
			t.Error("the Update whose fn called Goexit committed")
		}
		wantWriterFree(t, db)
	})
	t.Run("Create's init", func(t *testing.T) {
		path := t.TempDir() + "/x.db"
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = bolttable.Create(context.Background(), path, storeSchema(t), storeOptions(), func(*bolttable.Tx) error {
				runtime.Goexit()
				return nil
			})
		}()
		await(t, done, "the leaving goroutine's end")
		wantNoDataFile(t, path)
		if w := workEntries(t, path); len(w) != 0 {
			t.Errorf("work/ holds %v, want nothing", w)
		}
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatalf("a Create after the one whose init called Goexit: %v", err)
		}
		closeDB(t, db)
	})
}

// wantWriterFree fails the test unless the next Update commits at once
// and no call is left in flight.
func wantWriterFree(t *testing.T, db *bolttable.DB) {
	t.Helper()
	if err := returns(t, "the Update", func() error {
		return db.Update(watchContext(t), func(tx *bolttable.Tx) error { return put(tx, "next") })
	}); err != nil {
		t.Errorf("the next Update = %v, want the writer free", err)
	}
	if n := bolttable.CallsInFlight(db); n != 0 {
		t.Errorf("%d calls in flight, want 0", n)
	}
}

func TestBatchCancelAfterFinishStoresNothing(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	db := openStore(t, newStore(t))
	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	got := joinInOrder(t, db, []context.Context{ctxA, nil},
		func(tx *bolttable.Tx) error { return put(tx, "a") },
		func(tx *bolttable.Tx) error {
			cancelA()
			return put(tx, "b")
		},
	)
	if err := await(t, got[0], "member A"); !errors.Is(err, context.Canceled) {
		t.Errorf("A = %v, want context.Canceled", err)
	}
	if err := await(t, got[1], "member B"); err != nil {
		t.Errorf("B = %v, want nil", err)
	}
	if stored(t, db, "a") || !stored(t, db, "b") {
		t.Errorf("stored a %v, b %v; want only B's key", stored(t, db, "a"), stored(t, db, "b"))
	}
}

func TestWritesAnswerAtOnce(t *testing.T) {
	for _, w := range writers {
		t.Run(w.name, func(t *testing.T) {
			db := openStore(t, newStore(t))
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			ran := false
			if err := w.w(ctx, db, func(*bolttable.Tx) error { ran = true; return nil }); !errors.Is(err, context.Canceled) || ran {
				t.Errorf("a done context = %v (fn ran %v), want context.Canceled and no run", err, ran)
			}
			if err := w.w(t.Context(), db, nil); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("a nil fn = %v, want ErrMisuse", err)
			}
			appErr := errors.New("app")
			if err := w.w(t.Context(), db, func(*bolttable.Tx) error { return appErr }); err != appErr {
				t.Errorf("fn's error answered as %v, want it as is", err)
			}
			closeDB(t, db)
			err := w.w(t.Context(), db, func(*bolttable.Tx) error { ran = true; return nil })
			if ce, ok := errors.AsType[*bolttable.ClosedError](err); !ok || ce.Store != "app" || ran {
				t.Errorf("after Close = %v (fn ran %v), want a *ClosedError for app", err, ran)
			}
		})
	}
}

func TestCloseWaitsForWritesInFlight(t *testing.T) {
	for _, w := range writers {
		t.Run(w.name, func(t *testing.T) {
			db := openStore(t, newStore(t))
			release := holdWriter(t, db, w.w)
			if err := expired(t, db.Close); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close while a write runs = %v, want context.DeadlineExceeded", err)
			}
			closed := make(chan error, 1)
			go func() { closed <- db.Close(closeContext(t)) }()
			select {
			case err := <-closed:
				t.Fatalf("Close returned %v while a write runs", err)
			case <-time.After(50 * time.Millisecond):
			}
			release()
			if err := await(t, closed, "Close"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUpdateAnswersItsRollbackPanic(t *testing.T) {
	errApp := errors.New("app")
	putX := func(tx *bolttable.Tx) error { return put(tx, "x") }
	for _, c := range []struct {
		name string
		arm  func(t *testing.T) // installs the case's fault; nil for none
		fn   func(cancel context.CancelFunc) func(*bolttable.Tx) error
		want error
	}{
		{"fn's error", nil, func(context.CancelFunc) func(*bolttable.Tx) error {
			return func(*bolttable.Tx) error { return errApp }
		}, errApp},
		{"a context that ended after the run", nil, func(cancel context.CancelFunc) func(*bolttable.Tx) error {
			return func(tx *bolttable.Tx) error { cancel(); return put(tx, "x") }
		}, context.Canceled},
		{"a failed engine commit", func(t *testing.T) {
			t.Cleanup(bolttable.SetCommitHook(func(func() error) error { return errors.New("the commit failed") }))
		}, func(context.CancelFunc) func(*bolttable.Tx) error { return putX }, bolttable.ErrCommit},
		{"a stamp write that failed", func(t *testing.T) { faultAt(t, "stamp") }, func(context.CancelFunc) func(*bolttable.Tx) error {
			return stampedPut("x")
		}, bolttable.ErrReadFault},
	} {
		t.Run(c.name, func(t *testing.T) {
			db := openStore(t, newStore(t))
			if c.arm != nil {
				c.arm(t)
			}
			restore := bolttable.SetRollbackPanicWith("engine rollback")
			t.Cleanup(restore)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := db.Update(ctx, c.fn(cancel))
			restore()
			if !errors.Is(err, c.want) || errors.Is(err, bolttable.ErrWriteFenced) || !slices.Equal(panicValues(err), []any{"engine rollback"}) {
				t.Errorf("Update = %v, want %v joined once with the rollback's *PanicError", err, c.want)
			}
			wantFenced(t, "the next Update", db.Update(t.Context(), putX))
		})
	}
}

func TestWriteHookGoexitLeavesNoEngineWriterHeld(t *testing.T) {
	observerExit := func(observed *atomic.Bool) func() {
		var once sync.Once
		return bolttable.SetTxIDRecorder(func(int) { once.Do(func() { observed.Store(true); runtime.Goexit() }) })
	}
	for _, c := range []struct {
		name     string
		set      func(observed *atomic.Bool) (restore func())
		observer bool    // the ID observer ends the goroutine, so fn never runs
		want     []error // what Close answers once the goroutine is gone
	}{
		{
			name:     "the transaction ID observer",
			set:      observerExit,
			observer: true,
		},
		{
			name: "the engine rollback",
			set:  func(*atomic.Bool) func() { return bolttable.SetRollbackGoexitFirst() },
			want: []error{bolttable.ErrWriteFenced, bolttable.ErrCloseFailed},
		},
		{
			name: "the observer, then the rollback of its transaction",
			set: func(observed *atomic.Bool) func() {
				observer := observerExit(observed)
				rollback := bolttable.SetRollbackGoexitFirst()
				return func() { rollback(); observer() }
			},
			observer: true,
			want:     []error{bolttable.ErrWriteFenced, bolttable.ErrCloseFailed},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			var observed, ran atomic.Bool
			restore := sync.OnceFunc(c.set(&observed))
			t.Cleanup(restore)
			exited := make(chan struct{})
			go func() {
				defer close(exited)
				_ = f.db.Update(t.Context(), func(*bolttable.Tx) error { ran.Store(true); return errMemberFails })
			}()
			await(t, exited, "the Update's goroutine")
			restore()
			if c.observer && (!observed.Load() || ran.Load()) {
				t.Errorf("the ID observer ended the goroutine: %v, fn ran: %v; want the observer's exit before fn", observed.Load(), ran.Load())
			}
			closed := make(chan error, 1)
			go func() { closed <- f.db.Close(closeContext(t)) }()
			err := await(t, closed, "Close: it waits forever on the engine writer lock the goroutine left")
			if len(c.want) == 0 && err != nil {
				t.Errorf("Close = %v, want nil: the observer's exit rolled its transaction back", err)
			}
			for _, w := range c.want {
				if !errors.Is(err, w) {
					t.Errorf("Close = %v, want %v: the rollback's exit abandons the engine and fences the open", err, w)
				}
			}
		})
	}
}

func TestWriteGoexitWhoseRollbackExitsReleasesTheWriter(t *testing.T) {
	t.Run("an Update with a writer queued behind it", func(t *testing.T) {
		f := newFixture(t)
		restore := sync.OnceFunc(bolttable.SetRollbackGoexitFirst())
		t.Cleanup(restore)
		entered, proceed := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(proceed) })
		defer release()
		go func() {
			_ = f.db.Update(t.Context(), func(*bolttable.Tx) error {
				close(entered)
				<-proceed
				runtime.Goexit()
				return nil
			})
		}()
		await(t, entered, "the exiting Update's fn")
		queued := make(chan error, 1)
		go func() {
			queued <- f.db.Update(t.Context(), func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
		}()
		blockedIn(t, "select", "bolttable/v2.(*writer).acquire(", "bolttable/v2.(*DB).update(")
		release()
		wantFenced(t, "the queued Update", await(t, queued, "the queued Update: the exiting rollback kept the writer"))
		restore()
		wantAbandonedClose(t, f.db)
	})
	t.Run("a Batch member", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		restore := sync.OnceFunc(bolttable.SetRollbackGoexitFirst())
		t.Cleanup(restore)
		got := joinInOrder(t, f.db, nil,
			func(*bolttable.Tx) error { runtime.Goexit(); return nil },
			func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
		if pe, ok := errors.AsType[*bolttable.PanicError](await(t, got[0], "the exiting member: the runner's exit left it unanswered")); !ok || pe.Value != (bolttable.Goexit{}) {
			t.Errorf("the exiting member answered %v, want a *PanicError with the Goexit value", pe)
		}
		wantFenced(t, "the member left", await(t, got[1], "the member left"))
		restore()
		wantAbandonedClose(t, f.db)
	})
}

// wantAbandonedClose closes db, whose engine a rollback abandoned, and
// fails the test unless Close answers the fence joined with
// ErrCloseFailed. Close is awaited, so one that waits on the engine's
// writer lock fails the test rather than hanging it.
func wantAbandonedClose(t *testing.T, db *bolttable.DB) {
	t.Helper()
	closed := make(chan error, 1)
	go func() { closed <- db.Close(closeContext(t)) }()
	if err := await(t, closed, "Close: it waits forever on the engine writer lock"); !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the fence joined with ErrCloseFailed", err)
	}
}
