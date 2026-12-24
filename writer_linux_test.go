package bolttable_test

import (
	"context"
	"errors"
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
	noErr(t, db.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, ok = bolttable.TxGet(r, []byte(key))
		return nil
	}))
	return ok
}

// servedID answers the engine transaction ID a read of db serves.
func servedID(t *testing.T, db *bolttable.DB) int {
	t.Helper()
	var id int
	noErr(t, db.View(t.Context(), func(r *bolttable.ReadTx) error {
		id = bolttable.ReadTxID(r)
		return nil
	}))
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
		before := bolttable.FormingMembers(db)
		out = append(out, goBatch(ctx, db, fn))
		eventually(t, "the call joining the group", func() bool { return bolttable.FormingMembers(db) != before })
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
				noErr(t, db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "next") }))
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
	// The bubbles' clocks move only while every goroutine in them is
	// durably blocked, so a call's enrollment never outlasts a delay.
	t.Run("fewer calls run after the delay", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, 100*time.Millisecond))
		synctest.Test(t, func(t *testing.T) {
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
		synctest.Test(t, func(t *testing.T) {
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
			noErr(t, errors.Join(await(t, a, "the first call"), await(t, b, "the second call")))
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
		noErr(t, await(t, ch, "a Batch call"))
	}
	if slices.Contains(ids, 0) {
		t.Fatalf("transaction IDs %v: a call ran in no transaction", ids)
	}
	return ids
}

// commitCount counts the engine Commit calls and those that returned nil.
// Under the options TestEngineOptionsAreDurable pins, each syncs the file.
type commitCount struct{ calls, returned atomic.Int32 }

// countCommits counts until the test ends.
func countCommits(t *testing.T) *commitCount {
	t.Helper()
	n := &commitCount{}
	t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
		n.calls.Add(1)
		err := commit()
		if err == nil {
			n.returned.Add(1)
		}
		return err
	}))
	return n
}

func TestBatchGroupSharesOneTransaction(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	db := openStore(t, newStore(t))
	commits := countCommits(t)
	ids := runGroup(t, db, 3)
	if ids[0] != ids[1] || ids[1] != ids[2] || commits.calls.Load() != 1 || commits.returned.Load() != 1 {
		t.Errorf("a full group ran in transactions %v with %d engine Commits (%d returned nil), want one", ids, commits.calls.Load(), commits.returned.Load())
	}
	for i := range 3 {
		if !stored(t, db, string(rune('a'+i))) {
			t.Errorf("member %d's key is not stored", i)
		}
	}
}

// TestUnchangedWriteCommitsNothing: a run that wrote nothing costs no engine
// Commit and still runs its AfterCommit functions, in order.
func TestUnchangedWriteCommitsNothing(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	db := openStore(t, newStore(t))
	commits := countCommits(t)
	before := servedID(t, db)
	var got events
	after := func(name string) func(*bolttable.Tx) error {
		return func(tx *bolttable.Tx) error { return tx.AfterCommit(func(context.Context) { got.add("%s", name) }) }
	}
	group := func(fns ...func(*bolttable.Tx) error) {
		t.Helper()
		allCommit(t, joinInOrder(t, db, nil, fns...))
	}
	if err := db.Update(t.Context(), after("update")); err != nil {
		t.Errorf("an Update that wrote nothing = %v, want nil", err)
	}
	group(after("m0"), after("m1"), after("m2"))
	if n := commits.calls.Load(); n != 0 || servedID(t, db) != before {
		t.Errorf("%d engine Commit calls and transaction ID %d, want none and %d", n, servedID(t, db), before)
	}
	if g := got.all(); !slices.Equal(g, []string{"update", "m0", "m1", "m2"}) {
		t.Errorf("AfterCommit ran %q, want each once in commit order", g)
	}
	group(noWrite, func(tx *bolttable.Tx) error { return put(tx, "x") }, noWrite)
	if n := commits.calls.Load(); n != 1 || servedID(t, db) != before+1 {
		t.Errorf("a group with one write: %d engine Commit calls and transaction ID %d, want 1 and %d", n, servedID(t, db), before+1)
	}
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

func TestGoexitInAWrite(t *testing.T) {
	t.Run("group member", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		db := openStore(t, newStore(t))
		var leaverRuns atomic.Int64
		got := joinInOrder(t, db, nil,
			func(tx *bolttable.Tx) error { return put(tx, "a") },
			func(tx *bolttable.Tx) error {
				leaverRuns.Add(1)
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
		if !ok || pe.Value != bolttable.Goexit {
			t.Fatalf("the leaving member = %v, want a *PanicError with Value Goexit{}", err)
		}
		if first, _, _ := strings.Cut(pe.Trace, "\n"); !strings.HasPrefix(first, pkgPath+".TestGoexitInAWrite.") {
			t.Errorf("Trace's first frame %q, want the function that called Goexit", first)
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
}

// wantWriterFree fails the test unless the next Update commits at once
// and no call is left in flight.
func wantWriterFree(t *testing.T, db *bolttable.DB) {
	t.Helper()
	if err := db.Update(watchContext(t), func(tx *bolttable.Tx) error { return put(tx, "next") }); err != nil {
		t.Errorf("the next Update = %v, want the writer free", err)
	}
	if n := bolttable.CallsInFlight(db); n != 0 {
		t.Errorf("%d calls in flight, want 0", n)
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
			if !errors.Is(err, bolttable.ErrClosed) || !strings.Contains(err.Error(), "app") || ran {
				t.Errorf("after Close = %v (fn ran %v), want ErrClosed naming the store app", err, ran)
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

// allCommit waits for the answer of each member of a group, which must be nil.
func allCommit(t *testing.T, members []<-chan error) {
	t.Helper()
	for i, ch := range members {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v, want nil", i, err)
		}
	}
}
