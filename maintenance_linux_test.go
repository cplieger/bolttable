package bolttable_test

import (
	"context"
	"encoding/binary"
	"errors"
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
		t.Errorf("the deletion's transactions began at %v, want two, the retry one second after the failure: a drain's stop and resume keep the pause", at)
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
				if drainFails {
					cancel()
					de, ok := errors.AsType[*bolttable.DrainError](await(t, closed, "Close"))
					if !ok || len(de.Holders) != 1 || de.Holders[0].Kind != bolttable.HolderUpdate {
						t.Errorf("the failed drain answered %v, want the Update alone: the deletion queued for the writer left at the drain", de)
					}
				}
				close(leave)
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

func TestRetiredDeletionLogsAfterItLeaves(t *testing.T) {
	path, build := clearedStore(t, 10)
	synctest.Test(t, func(t *testing.T) {
		// The handler's channels are the bubble's, so a Handle waiting on
		// release is durably blocked.
		h := &blockingLog{recorder: &recorder{}, name: "bolttable.retired.deleted", entered: make(chan struct{}), release: make(chan struct{})}
		db, err := openWith(t, path, build, bolttable.Options{Logger: slog.New(h)})
		if err != nil {
			t.Fatal(err)
		}
		await(t, h.entered, "the deletion's last line")
		closed := make(chan error, 1)
		go func() { closed <- db.Close(closeContext(t)) }()
		synctest.Wait()
		select {
		case err := <-closed:
			if err != nil {
				t.Errorf("Close while the deletion's last line is held = %v", err)
			}
		default:
			t.Error("Close waited on a deletion that had finished: its last line is logged after it left")
		}
		close(h.release)
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRetiredDeletionGoexitEndsIt(t *testing.T) {
	path, build := clearedStore(t, 10)
	synctest.Test(t, func(t *testing.T) {
		db, err := openWith(t, path, build, retiredFault(bolttable.Options{}, func() error { runtime.Goexit(); return nil }))
		if err != nil {
			t.Fatal(err)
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
			t.Fatal("Close waits on the holder of a deletion whose goroutine exited")
		}
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttable.ErrMaintenanceExit) {
			t.Errorf("the deletion whose goroutine exited answered %v, want ErrMaintenanceExit", err)
		}
	})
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
	t.Cleanup(bolttable.SetRetiredTxHook(rec.record))
	db, err := openWith(t, path, cl, bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	if txs := rec.seen(); len(txs) != 3 {
		t.Errorf("the deletion removed 2,502 empty buckets in %d transactions, want 3: each removal is charged to the 1,000-entry bound", len(txs))
	}
	if n, b := retiredKeys(t, path); n != 0 || b {
		t.Errorf("after the deletion: %d retired keys, buckets %v, want none", n, b)
	}
}

func TestRetiredDeletionCountsCommittedRows(t *testing.T) {
	path, build := clearedStore(t, 10)
	rec, logger := newRecorder()
	f := &failingFirst{n: 1}
	txs := &retiredTxs{}
	t.Cleanup(bolttable.SetRetiredTxHook(txs.record))
	synctest.Test(t, func(t *testing.T) {
		db, err := openWith(t, path, build, retiredFault(bolttable.Options{Logger: logger}, f.fault))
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
	keys := txs.seen()
	if len(keys) != 2 || keys[0] != keys[1] || !slices.Equal(rows, []string{strconv.Itoa(keys[1])}) {
		t.Errorf("the deletion's transactions deleted %v keys and it logged rows %v, want two equal transactions and the second's count alone: the failed one rolled back", keys, rows)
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
		go func() { ended <- bolttable.WaitRetiredDeletion(t.Context(), db) }()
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
		_ = db.Close(closeContext(t))
	})
}
