package bolttable_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"go.etcd.io/bbolt"
)

// errFull is the storage failure the deletion's tests inject.
var errFull = errors.New("no space left on device")

// clearedStore is a closed store whose next open under the returned
// contract clears app.t, holding rows rows, into the retired area.
func clearedStore(t *testing.T, rows int) (string, contract) {
	t.Helper()
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(rows))
	return path, revised(cl, "app.t", "b")
}

// failingFirst fails the first n transactions of the deletion and
// records when each began.
type failingFirst struct {
	mu sync.Mutex
	at []time.Time
	n  int
}

func (f *failingFirst) fault() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = append(f.at, time.Now())
	if len(f.at) <= f.n {
		return errFull
	}
	return nil
}

func (f *failingFirst) began() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.at)
}

// messages answers how many records of each message rec handled.
func messages(rec *recorder) map[string]int {
	n := map[string]int{}
	for _, r := range rec.all() {
		n[r.Message]++
	}
	return n
}

func TestRetiredDeletionKeepsItsRetryAcrossADrain(t *testing.T) {
	path, build := clearedStore(t, 10)
	f := &failingFirst{n: 1}
	o := retiredFault(bolttable.Options{Logger: slog.New(slog.DiscardHandler)}, f.fault)
	synctest.Test(t, func(t *testing.T) {
		db, err := openWith(t, path, build, o)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(retryPart)
		if held := failDrain(t, db); len(held) != 1 || held[0].Kind != bolttable.HolderView {
			t.Errorf("the failed drain named %v, want the View alone: the deletion left at the drain", held)
		}
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
			t.Errorf("the resumed deletion answered %v, want it finished", err)
		}
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
	})
	if at := f.began(); len(at) != 2 || at[1].Sub(at[0]) != time.Second {
		t.Errorf("the deletion's transactions began at %v, want two, the retry one second after the failure: a drain %v into the pause keeps its end", at, retryPart)
	}
}

// retryPart is how far into the deletion's one-second retry pause a test
// begins its drain.
const retryPart = 400 * time.Millisecond

func TestRetiredDeletionLeavesItsPauseAtClose(t *testing.T) {
	path, build := clearedStore(t, 10)
	f := &failingFirst{n: 1}
	synctest.Test(t, func(t *testing.T) {
		db, err := openWith(t, path, build, retiredFault(bolttable.Options{Logger: slog.New(slog.DiscardHandler)}, f.fault))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		start := time.Now()
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("the deletion closed in its retry pause answered %v, want ErrClosed", err)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("Close and the deletion's leaving took %v, want no time: the drain's stop ends its pause", waited)
		}
	})
	if n := len(f.began()); n != 1 {
		t.Errorf("the deletion began %d transactions, want the one that failed", n)
	}
}

func TestRetiredDeletionStopsWhenADrainMeetsItsFourthFailure(t *testing.T) {
	path, build := clearedStore(t, 10)
	rec, logger := newRecorder()
	var txs atomic.Int32
	synctest.Test(t, func(t *testing.T) {
		// The fault's channels are the bubble's, so the parked transaction
		// is durably blocked.
		parked, fail := make(chan struct{}), make(chan struct{})
		release4 := sync.OnceFunc(func() { close(fail) })
		defer release4()
		db, err := openWith(t, path, build, retiredFault(bolttable.Options{Logger: logger}, func() error {
			if txs.Add(1) == 4 {
				close(parked)
				<-fail
			}
			return errFull
		}))
		if err != nil {
			t.Fatal(err)
		}
		await(t, parked, "the fourth transaction")
		inView, leave := make(chan struct{}), make(chan struct{})
		viewDone := make(chan error, 1)
		go func() {
			viewDone <- db.View(t.Context(), func(*bolttable.ReadTx) error {
				close(inView)
				<-leave
				return nil
			})
		}()
		release := sync.OnceFunc(func() { close(leave) })
		defer release()
		await(t, inView, "the View")
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- db.Close(ctx) }()
		synctest.Wait()
		release4()
		synctest.Wait()
		cancel()
		if de, ok := errors.AsType[*bolttable.DrainError](await(t, closed, "Close")); !ok || len(de.Holders) != 1 || de.Holders[0].Kind != bolttable.HolderView {
			t.Errorf("the failed drain answered %v, want the View alone: the fourth failure ended the deletion", de)
		}
		release()
		if err := await(t, viewDone, "the View"); err != nil {
			t.Fatal(err)
		}
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, errFull) {
			t.Errorf("the deletion answered %v, want its fourth failure", err)
		}
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
	})
	if got := messages(rec); got["bolttable.retired.retried"] != 3 || got["bolttable.retired.stopped"] != 1 || got["bolttable.retired.deleted"] != 0 {
		t.Errorf("the deletion logged %v, want three retried, one stopped and no deleted", got)
	}
	if n := txs.Load(); n != 4 {
		t.Errorf("the deletion began %d transactions, want four: the resume after the failed drain starts no fifth", n)
	}
}

func TestRetiredDeletionLeavesTheWriterQueueForADrain(t *testing.T) {
	for _, drainFails := range []bool{true, false} {
		name := map[bool]string{true: "the drain fails", false: "the drain succeeds"}[drainFails]
		t.Run(name, func(t *testing.T) {
			path, build := clearedStore(t, 10)
			f := &failingFirst{n: 3}
			rec, logger := newRecorder()
			s, all := build.declare(t)
			users := all["app.t"].(*bolttable.Table[uint64, row])
			synctest.Test(t, func(t *testing.T) {
				db, err := bolttable.Open(t.Context(), path, s, retiredFault(bolttable.Options{Name: "app", Logger: logger}, f.fault))
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(2*time.Second + time.Second/2)
				synctest.Wait()
				inUpdate, leave := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(leave) })
				defer release()
				updated := make(chan error, 1)
				go func() {
					updated <- db.Update(t.Context(), func(tx *bolttable.Tx) error {
						close(inUpdate)
						<-leave
						return users.Put(tx, 1, &row{N: 1})
					})
				}()
				await(t, inUpdate, "the Update")
				time.Sleep(time.Second)
				synctest.Wait()
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				closed := make(chan error, 1)
				go func() { closed <- db.Close(ctx) }()
				synctest.Wait()
				queued, cancelQueued := context.WithTimeout(t.Context(), time.Millisecond)
				if _, err := bolttable.WaitRetiredDeletion(queued, db); !errors.Is(err, bolttable.ErrClosed) {
					t.Errorf("while the drain waits for the Update the deletion answered %v, want ErrClosed: the drain's stop ends its writer wait", err)
				}
				cancelQueued()
				if drainFails {
					cancel()
					de, ok := errors.AsType[*bolttable.DrainError](await(t, closed, "Close"))
					if !ok || len(de.Holders) != 1 || de.Holders[0].Kind != bolttable.HolderUpdate {
						t.Errorf("the failed drain answered %v, want the Update alone: the deletion queued for the writer left at the drain", de)
					}
				}
				release()
				if err := await(t, updated, "the Update"); err != nil {
					t.Fatal(err)
				}
				if !drainFails {
					if err := await(t, closed, "Close"); err != nil {
						t.Fatal(err)
					}
					return
				}
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
					t.Errorf("the resumed deletion answered %v, want it finished by its fourth transaction", err)
				}
				if err := db.Close(closeContext(t)); err != nil {
					t.Fatal(err)
				}
			})
			got, want := messages(rec), map[bool][3]int{true: {3, 0, 1}, false: {3, 0, 0}}[drainFails]
			if [3]int{got["bolttable.retired.retried"], got["bolttable.retired.stopped"], got["bolttable.retired.deleted"]} != want {
				t.Errorf("the deletion logged %d retried, %d stopped, %d deleted, want %v: a drain refuses no transaction of its own", got["bolttable.retired.retried"], got["bolttable.retired.stopped"], got["bolttable.retired.deleted"], want)
			}
			if n := len(f.began()); n != map[bool]int{true: 4, false: 3}[drainFails] {
				t.Errorf("the deletion began %d transactions, want the three failures and, after a failed drain, the fourth", n)
			}
		})
	}
}

// blockingLog is a log handler that holds the record named name until
// release closes.
type blockingLog struct {
	*recorder
	name    string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingLog) WithAttrs([]slog.Attr) slog.Handler { return b }
func (b *blockingLog) WithGroup(string) slog.Handler      { return b }

func (b *blockingLog) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == b.name {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return b.recorder.Handle(ctx, r)
}

func TestRetiredDeletionLogsOutsideItsTransactions(t *testing.T) {
	for _, c := range []struct {
		name, line string
		failures   int
		want       error // the deletion's answer once the line is released
	}{
		{name: "its last line", line: "bolttable.retired.deleted"},
		{name: "a retry's line", line: "bolttable.retired.retried", failures: 1, want: bolttable.ErrClosed},
	} {
		t.Run(c.name, func(t *testing.T) {
			path, build := clearedStore(t, 10)
			f := &failingFirst{n: c.failures}
			synctest.Test(t, func(t *testing.T) {
				// The handler's channels are the bubble's, so a Handle waiting
				// on release is durably blocked.
				h := &blockingLog{recorder: &recorder{}, name: c.line, entered: make(chan struct{}), release: make(chan struct{})}
				db, err := openWith(t, path, build, retiredFault(bolttable.Options{Logger: slog.New(h)}, f.fault))
				if err != nil {
					t.Fatal(err)
				}
				await(t, h.entered, c.line)
				closed := make(chan error, 1)
				go func() { closed <- db.Close(closeContext(t)) }()
				synctest.Wait()
				select {
				case err := <-closed:
					if err != nil {
						t.Errorf("Close while the deletion's %s line is held = %v", c.line, err)
					}
				default:
					t.Errorf("Close waited on the deletion's %s line: a drain waits only for its transactions", c.line)
				}
				close(h.release)
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, c.want) {
					t.Errorf("the deletion answered %v once its line was released, want %v", err, c.want)
				}
			})
		})
	}
}

type goexitLog struct {
	*recorder
	name  string
	exits atomic.Int32
}

func (g *goexitLog) WithAttrs([]slog.Attr) slog.Handler { return g }
func (g *goexitLog) WithGroup(string) slog.Handler      { return g }

func (g *goexitLog) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == g.name {
		g.exits.Add(1)
		runtime.Goexit()
	}
	return g.recorder.Handle(ctx, r)
}

func TestRetiredDeletionGoexitEndsIt(t *testing.T) {
	for _, c := range []struct {
		name     string
		line     string // the log line that exits; empty for the transaction's fault
		meta     bool   // Faults.AfterMeta of its commit exits instead
		failures int
	}{
		{name: "in its transaction"},
		{name: "in Faults.AfterMeta of its commit", meta: true},
		{name: "in a retry's log line", line: "bolttable.retired.retried", failures: 1},
		{name: "in its last log line", line: "bolttable.retired.deleted"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path, build := clearedStore(t, 10)
			f := &failingFirst{n: c.failures}
			var committing atomic.Bool
			var exitAt atomic.Int64
			fault := f.fault
			switch {
			case c.meta:
				// A second of bubble time first, so the open's own records
				// are older than the deletion's.
				fault = func() error { time.Sleep(time.Second); committing.Store(true); return f.fault() }
			case c.line == "":
				fault = func() error { f.fault(); runtime.Goexit(); return nil }
			}
			o := retiredFault(bolttable.Options{Logger: slog.New(&goexitLog{recorder: &recorder{}, name: c.line})}, fault)
			if c.meta {
				o = bolttabletest.WithFaults(o, bolttabletest.Faults{
					Upgrade: func(st bolttabletest.UpgradeStep) error {
						if st.Kind == bolttabletest.StepRetiredChunk {
							return fault()
						}
						return nil
					},
					AfterMeta: func(cm bolttabletest.Commit) bool {
						if cm.Library && committing.CompareAndSwap(true, false) {
							exitAt.Store(time.Now().UnixNano())
							runtime.Goexit()
						}
						return false
					},
				})
			}
			synctest.Test(t, func(t *testing.T) {
				db, err := openWith(t, path, build, o)
				if err != nil {
					t.Fatal(err)
				}
				if c.meta {
					time.Sleep(2 * time.Second) // past the fault's second
				}
				synctest.Wait()
				closed := make(chan error, 1)
				go func() { closed <- db.Close(closeContext(t)) }()
				synctest.Wait()
				select {
				case err := <-closed:
					if err != nil {
						t.Errorf("Close after the deletion's goroutine exited = %v", err)
					}
				default:
					t.Fatal("Close waits on a deletion whose goroutine exited")
				}
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttable.ErrMaintenanceExit) {
					t.Errorf("the deletion whose goroutine exited answered %v, want ErrMaintenanceExit", err)
				}
				if r := db.WriteHealth().Record(); c.meta && (r.LastOK.Before(time.Unix(0, exitAt.Load())) || r.Failing) {
					t.Errorf("the write health after the exited AfterMeta = %+v, want its commit recorded as succeeded", r)
				}
			})
			if n := len(f.began()); n != 1 {
				t.Errorf("the deletion began %d transactions, want 1: an abnormal exit ends it for good", n)
			}
		})
	}
}

func TestRetiredDeletionLogsACompletionADrainOverlaps(t *testing.T) {
	path, build := clearedStore(t, 10)
	rec, logger := newRecorder()
	synctest.Test(t, func(t *testing.T) {
		ready := make(chan *bolttable.DB, 1)
		closed := make(chan error, 1)
		var once sync.Once
		restoreWorkerHook(t, bolttable.SetRetiredTxHook(func(int) {
			once.Do(func() {
				db := <-ready
				go func() { closed <- db.Close(closeContext(t)) }()
				synctest.Wait()
			})
		}))
		db, err := openWith(t, path, build, bolttable.Options{Logger: logger})
		if err != nil {
			t.Fatal(err)
		}
		ready <- db
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
			t.Errorf("the deletion whose last transaction a Close overlapped answered %v, want it finished", err)
		}
		if err := await(t, closed, "Close"); err != nil {
			t.Fatal(err)
		}
	})
	if got := messages(rec)["bolttable.retired.deleted"]; got != 1 {
		t.Errorf("the deletion logged bolttable.retired.deleted %d times, want once: a drain after its last commit leaves it finished", got)
	}
}

func TestOnOpenClearWaitsForAdmission(t *testing.T) {
	s, _, pages := faultSchema(t, false)
	path := newStore(t)
	var deletions atomic.Int32
	o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(step bolttabletest.UpgradeStep) error {
		if step.Kind == bolttabletest.StepRetiredChunk {
			deletions.Add(1)
		}
		return nil
	}})
	synctest.Test(t, func(t *testing.T) {
		l := newLive(t, path, s, o)
		var db *bolttable.DB
		mustOnOpen(t, l, func(ctx context.Context, d *bolttable.DB, _ bolttable.Report) error {
			db = d
			if err := d.Update(ctx, func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: 1}) }); err != nil {
				return err
			}
			return d.Update(ctx, func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				if err := tx.Clear(pages); err != nil {
					return err
				}
				return ackAll(tx)
			})
		})
		var during int32
		mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
			synctest.Wait()
			during = deletions.Load()
			return nil
		})
		if err := l.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		if during != 0 {
			t.Errorf("the deletion began %d transactions while the OnOpen hooks ran, want none before admission", during)
		}
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
			t.Fatal(err)
		}
		if deletions.Load() == 0 {
			t.Error("the hook's clear was never deleted after admission")
		}
	})
}

func TestRetiredDeletionBoundsBucketRemovals(t *testing.T) {
	// retired/1/ holds 2,500 empty buckets: with retired/1/ and retired/
	// themselves, 2,502 removals, at most 1,000 per transaction.
	for _, c := range []struct {
		crash int // the transaction a simulated crash stops before its commit; 0 for none
		left  int // the empty buckets left under retired/1/ once the deletion stopped
	}{{crash: 2, left: 1500}, {crash: 3, left: 500}, {}} {
		name := fmt.Sprintf("a crash at transaction %d", c.crash)
		if c.crash == 0 {
			name = "no crash"
		}
		t.Run(name, func(t *testing.T) {
			cl := clearable()
			path := createContract(t, cl)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				lib := tx.Bucket(bolttable.LibraryBucket)
				if err := lib.Put([]byte("attempts"), binary.BigEndian.AppendUint64(nil, 1)); err != nil {
					return err
				}
				r, err := lib.CreateBucket([]byte("retired"))
				if err != nil {
					return err
				}
				one, err := r.CreateBucket(binary.BigEndian.AppendUint64(nil, 1))
				if err != nil {
					return err
				}
				for i := range 2500 {
					if _, err := one.CreateBucket(binary.BigEndian.AppendUint64(nil, uint64(i))); err != nil {
						return err
					}
				}
				return nil
			})
			rec := &retiredTxs{}
			restoreWorkerHook(t, bolttable.SetRetiredTxHook(rec.record))
			db, err := openWith(t, path, cl, bolttabletest.WithFaults(bolttable.Options{}, bolttabletest.Faults{Upgrade: func(st bolttabletest.UpgradeStep) error {
				if st.Kind == bolttabletest.StepRetiredChunk && st.N == c.crash {
					return bolttabletest.ErrCrash
				}
				return nil
			}}))
			if err != nil {
				t.Fatal(err)
			}
			want := error(nil)
			if c.crash != 0 {
				want = bolttabletest.ErrCrash
			}
			if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, want) {
				t.Fatalf("the deletion answered %v, want %v", err, want)
			}
			closeDB(t, db)
			if c.crash != 0 {
				if left := retiredChildren(t, path); left != c.left {
					t.Errorf("%d empty buckets left under retired/1/ after %d committed transactions, want %d: each removal is charged to the 1,000-entry bound", left, c.crash-1, c.left)
				}
				return
			}
			if txs := rec.seen(); len(txs) != 3 {
				t.Errorf("the deletion removed 2,502 empty buckets in %d transactions, want 3", len(txs))
			}
			if n, b := retiredKeys(t, path); n != 0 || b {
				t.Errorf("after the deletion: %d retired keys, buckets %v, want none", n, b)
			}
		})
	}
}

// retiredChildren counts the buckets under retired/1/ of the closed store.
func retiredChildren(t *testing.T, path string) (n int) {
	t.Helper()
	readEngine(t, path, func(tx *bbolt.Tx) error {
		one := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("retired")).Bucket(binary.BigEndian.AppendUint64(nil, 1))
		return one.ForEach(func(_, v []byte) error {
			if v == nil {
				n++
			}
			return nil
		})
	})
	return n
}

func TestRetiredDeletionCountsCommittedRows(t *testing.T) {
	// The reopen's first deletion transaction fails in its engine commit,
	// before its meta write, or its hook answers nil when the engine never
	// committed: either way its keys never left the store.
	for _, c := range []struct {
		name string
		fail error
	}{{"a failed engine commit", errFull}, {"a commit hook's nil without the engine's commit", nil}} {
		t.Run(c.name, func(t *testing.T) {
			path, build := clearedStore(t, 10)
			// A first open clears the table and its deletion crashes before its
			// commit, so the closed store holds every retired key.
			db, err := openWith(t, path, build, bolttabletest.WithFaults(bolttable.Options{}, bolttabletest.Faults{Upgrade: func(st bolttabletest.UpgradeStep) error {
				if st.Kind == bolttabletest.StepRetiredChunk {
					return bolttabletest.ErrCrash
				}
				return nil
			}}))
			if err != nil {
				t.Fatal(err)
			}
			if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttabletest.ErrCrash) {
				t.Fatalf("the first open's deletion answered %v, want its crash", err)
			}
			closeDB(t, db)
			want, _ := retiredKeys(t, path)
			var armed atomic.Bool
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if armed.CompareAndSwap(true, false) {
					return c.fail
				}
				return commit()
			}))
			rec, logger := newRecorder()
			synctest.Test(t, func(t *testing.T) {
				var once sync.Once
				db, err := openWith(t, path, build, retiredFault(bolttable.Options{Logger: logger}, func() error {
					once.Do(func() { armed.Store(true) })
					return nil
				}))
				if err != nil {
					t.Fatal(err)
				}
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
					t.Fatal(err)
				}
			})
			var rows []string
			for _, r := range rec.all() {
				if r.Message == "bolttable.retired.deleted" {
					rows = append(rows, attrs(r)["rows"].String())
				}
			}
			if got := messages(rec)["bolttable.retired.retried"]; want == 0 || got != 1 || !slices.Equal(rows, []string{strconv.Itoa(want)}) {
				t.Errorf("the deletion of %d retired keys logged %d retries and rows %v, want one retry and %d: the failed commit's keys count once, when they commit", want, got, rows, want)
			}
		})
	}
}

func TestRetiredUnknownCommitWaitsBehindNoCallback(t *testing.T) {
	path, build := clearedStore(t, 10)
	s, all := build.declare(t)
	users := all["app.t"].(*bolttable.Table[uint64, row])
	var unknown atomic.Bool
	f := &failingFirst{n: 1}
	synctest.Test(t, func(t *testing.T) {
		// The callback's channels are the bubble's, so a callback waiting
		// on leave is durably blocked.
		entered, leave := make(chan struct{}), make(chan struct{})
		var once sync.Once
		o := bolttabletest.WithFaults(bolttable.Options{
			Name:     "app",
			Logger:   slog.New(slog.DiscardHandler),
			OnCommit: func(context.Context, bolttable.Change) { once.Do(func() { close(entered); <-leave }) },
		}, bolttabletest.Faults{
			Upgrade: func(st bolttabletest.UpgradeStep) error {
				if st.Kind == bolttabletest.StepRetiredChunk {
					return f.fault()
				}
				return nil
			},
			AfterMeta: func(c bolttabletest.Commit) bool { return c.Library && unknown.Load() },
		})
		db, err := bolttable.Open(t.Context(), path, s, o)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		unknown.Store(true)
		updated := make(chan error, 1)
		go func() {
			updated <- db.Update(t.Context(), func(tx *bolttable.Tx) error { return users.Put(tx, 1, &row{N: 1}) })
		}()
		await(t, entered, "the app's callback")
		ended := make(chan error, 1)
		go func() {
			_, err := bolttable.WaitRetiredDeletion(t.Context(), db)
			ended <- err
		}()
		time.Sleep(time.Second)
		synctest.Wait()
		waiting := false
		select {
		case err := <-ended:
			if !errors.Is(err, bolttable.ErrCommitUnknown) {
				t.Errorf("the deletion answered %v, want its commit of unknown outcome", err)
			}
		default:
			waiting = true
			t.Error("the deletion's unknown commit waits behind the app's callback: a library commit has no revision to deliver")
		}
		close(leave)
		if err := await(t, updated, "the Update"); err != nil {
			t.Fatal(err)
		}
		if waiting {
			await(t, ended, "the deletion")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := db.Update(ctx, func(tx *bolttable.Tx) error { return users.Put(tx, 2, &row{N: 2}) }); !errors.Is(err, bolttable.ErrWriteFenced) {
			t.Errorf("an Update after the app's callback answered %v, want the fence at once: the unknown library commit queued no delivery", err)
		}
		_ = db.Close(closeContext(t))
	})
}
