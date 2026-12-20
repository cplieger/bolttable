package bolttable_test

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// openRetention opens path under s with the tests' store options and
// retention, closed when the test ends.
func openRetention(t *testing.T, path string, s *bolttable.Schema, retention int) *bolttable.DB {
	t.Helper()
	o := storeOptions()
	o.Retention = retention
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, s, o) })
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db
}

// commitRange puts keys from to through into users, one Update each, so
// each stores the next revision.
func commitRange(t *testing.T, db *bolttable.DB, users *bolttable.Table[uint64, row], from, through uint64) {
	t.Helper()
	for k := from; k <= through; k++ {
		if err := returns(t, "the Update", func() error { return db.Update(t.Context(), putRow(users, k, int(k))) }); err != nil {
			t.Fatal(err)
		}
	}
}

// growLog makes db's log hold revisions 1 to head: an Update of key 1
// stores revision 1, then one hand edit writes entries 2 to head, each an
// app commit with no subject, and the head record (head, 0).
func growLog(t *testing.T, db *bolttable.DB, users *bolttable.Table[uint64, row], head uint64) {
	t.Helper()
	commitRange(t, db, users, 1, 1)
	handEdit(t, db, func(tx *bolttable.Tx) error {
		for r := uint64(2); r <= head; r++ {
			if err := bolttable.PutLogEntry(tx, r, []byte{0, 0, 0}); err != nil {
				return err
			}
		}
		return bolttable.SetHead(tx, head, 0)
	})
}

// trimTx is one transaction of an open's trim as the trim hook saw it.
type trimTx struct {
	id            int
	from, through uint64
}

// trimRecorder records the open's trim transactions until the test ends.
// When block is set, the hook signals first after the trim's first
// transaction and waits for release.
type trimRecorder struct {
	mu      sync.Mutex
	txs     []trimTx
	ids     []int
	first   chan struct{}
	release chan struct{}
	once    sync.Once
}

func recordTrim(t *testing.T, block bool) *trimRecorder {
	t.Helper()
	tr := &trimRecorder{first: make(chan struct{}), release: make(chan struct{})}
	if !block {
		tr.unblock()
	}
	t.Cleanup(tr.unblock)
	restoreWorkerHook(t, bolttable.SetTxIDRecorder(func(id int) {
		tr.mu.Lock()
		tr.ids = append(tr.ids, id)
		tr.mu.Unlock()
	}))
	restoreWorkerHook(t, bolttable.SetLogTrimTxHook(func(id int, from, through uint64) {
		tr.mu.Lock()
		tr.txs = append(tr.txs, trimTx{id, from, through})
		n := len(tr.txs)
		tr.mu.Unlock()
		if n == 1 {
			close(tr.first)
		}
		<-tr.release
	}))
	return tr
}

func (tr *trimRecorder) unblock() { tr.once.Do(func() { close(tr.release) }) }

// seen answers the trim transactions recorded so far.
func (tr *trimRecorder) seen() []trimTx {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.txs)
}

// waitFirst waits for the trim's first transaction.
func (tr *trimRecorder) waitFirst(t *testing.T) {
	t.Helper()
	await(t, tr.first, "the open's trim's first transaction")
}

// waitTrim waits for db's open's trim to stop and requires that it
// finished.
func waitTrim(t *testing.T, db *bolttable.DB) {
	t.Helper()
	if err := join(t, "the log trim", bolttable.WaitLogTrim, db); err != nil {
		t.Fatalf("the open's trim stopped with %v", err)
	}
}

func waitsForWriter(t *testing.T, caller string) {
	t.Helper()
	blockedIn(t, "select", "bolttable/v2.(*writer).acquire(", caller)
}

func TestRetentionTrimsOnePerCommit(t *testing.T) {
	t.Run("one entry per commit", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openRetention(t, path, s, 5)
		commitRows(t, db, users, 5)
		wantPage(t, "Since(0) at head 5", since(t, db, 0, 10), []uint64{1, 2, 3, 4, 5}, false)
		commitRange(t, db, users, 6, 6)
		wantFull(t, "Since(0) after the sixth commit", since(t, db, 0, 10))
		wantPage(t, "Since(1) after the sixth commit", since(t, db, 1, 10), []uint64{2, 3, 4, 5, 6}, false)
		view(t, db, func(r *bolttable.ReadTx) {
			if _, found, err := users.Get(r, 1); err != nil || !found {
				t.Errorf("row 1 after the trim: found %v (%v), want the row kept", found, err)
			}
		})
		closeDB(t, db)

		tr := recordTrim(t, false)
		db = openRetention(t, path, s, 2)
		waitTrim(t, db)
		if got := tr.seen(); len(got) != 1 || got[0].from != 2 || got[0].through != 4 {
			t.Errorf("the reopen's trim ran %+v, want one transaction deleting 2 to 4", got)
		}
		wantFull(t, "Since(3) after the reopen", since(t, db, 3, 10))
		wantPage(t, "Since(4) after the reopen", since(t, db, 4, 10), []uint64{5, 6}, false)
	})

	t.Run("an open's trim after a retention cut", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openSchema(t, path, s)
		growLog(t, db, users, 2105)
		closeDB(t, db)

		tr := recordTrim(t, true)
		opened := make(chan *bolttable.DB, 1)
		go func() {
			o := storeOptions()
			o.Retention = 2
			db, err := bolttable.Open(t.Context(), path, s, o)
			if err != nil {
				t.Error(err)
			}
			opened <- db
		}()
		db = await(t, opened, "Open's answer while its trim is held")
		if db == nil {
			t.FailNow()
		}
		closeAtEnd(t, db)
		t.Cleanup(tr.unblock)
		tr.waitFirst(t)

		wantFull(t, "Since(999) after the trim's first transaction", since(t, db, 999, 10))
		wantPage(t, "Since(1000) after the trim's first transaction", since(t, db, 1000, 1), []uint64{1001}, true)
		commitRange(t, db, users, 2, 2)
		wantFull(t, "Since(1000) after a commit at the cut retention", since(t, db, 1000, 10))
		wantPage(t, "Since(1001) after a commit at the cut retention", since(t, db, 1001, 1), []uint64{1002}, true)

		tr.unblock()
		waitTrim(t, db)
		wantPage(t, "Since(2104) after the trim", since(t, db, 2104, 10), []uint64{2105, 2106}, false)

		got := tr.seen()
		if len(got) != 3 {
			t.Fatalf("the trim ran %d transactions (%+v), want 3 of at most 1,000 keys", len(got), got)
		}
		if got[0].from != 1 || got[0].through != 1000 {
			t.Errorf("the first transaction deleted %d to %d, want 1 to 1000", got[0].from, got[0].through)
		}
		if got[1].from != 1002 {
			t.Errorf("the second transaction started at %d, want the first key 1002", got[1].from)
		}
		ids := map[int]bool{}
		tr.mu.Lock()
		recorded := slices.Clone(tr.ids)
		tr.mu.Unlock()
		for i, x := range got {
			if x.through < x.from || x.through-x.from >= 1000 {
				t.Errorf("transaction %d deleted %d to %d, want 1 to 1,000 keys", i, x.from, x.through)
			}
			if i > 0 && x.from <= got[i-1].through {
				t.Errorf("transaction %d started at %d, not above the previous one's %d: the trim deletes lowest first", i, x.from, got[i-1].through)
			}
			if ids[x.id] || !slices.Contains(recorded, x.id) {
				t.Errorf("transaction %d ran in engine transaction %d, want its own recorded write transaction", i, x.id)
			}
			ids[x.id] = true
		}
	})
	t.Run("a fence latched while the trim waits for the writer stops it", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openSchema(t, path, s)
		growLog(t, db, users, 2105)
		closeDB(t, db)

		tr := recordTrim(t, true)
		defer tr.unblock()
		var unknown atomic.Bool
		o := storeOptions()
		o.Retention = 2
		db, err := bolttable.Open(t.Context(), path, s, bolttabletest.WithFaults(o, bolttabletest.Faults{
			AfterMeta: func(bolttabletest.Commit) bool { return unknown.CompareAndSwap(true, false) },
		}))
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		tr.waitFirst(t)

		// The trim leaves while the fencing commit still holds the writer.
		var during error
		restore := sync.OnceFunc(bolttable.SetLatchHook(func(step int) {
			if step == 3 {
				ctx, cancel := context.WithTimeout(t.Context(), waitLimit()/2)
				defer cancel()
				_, during = bolttable.WaitLogTrim(ctx, db)
			}
		}))
		defer restore()
		err = db.Update(t.Context(), func(tx *bolttable.Tx) error {
			tr.unblock()
			blockedIn(t, "select", "bolttable/v2.(*writer).acquireUntil(", "bolttable/v2.(*DB).maintain(")
			unknown.Store(true)
			return putRow(users, 2, 2)(tx)
		})
		restore()
		wantUnknown(t, "the app commit", err)
		fe := fenceOf(t, db)
		if got, ok := errors.AsType[*bolttable.WriteFenceError](during); !ok || got != fe {
			t.Errorf("while the fencing commit held the writer the open's trim answered %v, want it stopped by the open's fence", during)
		}
		if got, ok := errors.AsType[*bolttable.WriteFenceError](join(t, "the log trim", bolttable.WaitLogTrim, db)); !ok || got != fe {
			t.Errorf("the open's trim stopped with %v, want the open's fence", got)
		}
		if got := tr.seen(); len(got) != 1 {
			t.Errorf("the trim ran %d transactions (%+v), want only the one before the fence", len(got), got)
		}
	})
	t.Run("a drain failing as the trim stops resumes it", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openSchema(t, path, s)
		growLog(t, db, users, 2105)
		closeDB(t, db)

		stopping, proceed := make(chan struct{}), make(chan struct{})
		var once sync.Once
		restoreWorkerHook(t, bolttable.SetLogTrimStopHook(func(err error) {
			if _, ok := errors.AsType[*bolttable.ClosedError](err); ok {
				once.Do(func() { close(stopping) })
				<-proceed
			}
		}))
		tr := recordTrim(t, true)
		defer tr.unblock()
		db = openRetention(t, path, s, 2)
		release := sync.OnceFunc(func() { close(proceed) })
		t.Cleanup(release)
		tr.waitFirst(t)

		inView, leave := make(chan struct{}), make(chan struct{})
		leaveView := sync.OnceFunc(func() { close(leave) })
		defer leaveView()
		viewDone := make(chan error, 1)
		go func() {
			viewDone <- db.View(t.Context(), func(*bolttable.ReadTx) error {
				close(inView)
				<-leave
				return nil
			})
		}()
		await(t, inView, "the View")
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- db.Close(ctx) }()
		waitDraining(t, db)
		tr.unblock()
		await(t, stopping, "the trim's stop for the drain")
		cancel()
		if err := await(t, closed, "Close"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Close with a View in flight = %v, want *DrainError for its cancelled context", err)
		} else if _, ok := errors.AsType[*bolttable.DrainError](err); !ok {
			t.Fatalf("Close with a View in flight = %v, want *DrainError", err)
		}
		release()
		leaveView()
		if err := await(t, viewDone, "the View"); err != nil {
			t.Fatal(err)
		}
		if err := join(t, "the log trim", bolttable.WaitLogTrim, db); err != nil {
			t.Fatalf("after the failed drain, the trim answered %v, want it resumed and finished", err)
		}
		wantFull(t, "Since(2102) after the resumed trim", since(t, db, 2102, 10))
		wantPage(t, "Since(2103) after the resumed trim", since(t, db, 2103, 10), []uint64{2104, 2105}, false)
	})
}

func TestRetentionZeroMeansDefault(t *testing.T) {
	path, s, users := liveStore(t)
	db := openRetention(t, path, s, 0)
	if got := db.Retention(); got != 10000 {
		t.Errorf("Retention() under a zero Retention = %d, want 10000", got)
	}
	growLog(t, db, users, 9999)
	commitRange(t, db, users, 2, 2)
	wantPage(t, "Since(0) at head 10,000", since(t, db, 0, 2), []uint64{1, 2}, true)
	commitRange(t, db, users, 3, 3)
	wantFull(t, "Since(0) at head 10,001", since(t, db, 0, 10))
	wantPage(t, "Since(1) at head 10,001", since(t, db, 1, 2), []uint64{2, 3}, true)
	closeDB(t, db)

	tr := recordTrim(t, false)
	db = openRetention(t, path, s, 0)
	waitTrim(t, db)
	if got := tr.seen(); len(got) != 0 {
		t.Errorf("a reopen at the default retention trimmed %+v, want nothing", got)
	}
	wantPage(t, "Since(1) after the reopen", since(t, db, 1, 1), []uint64{2}, true)
	closeDB(t, db)

	db = openRetention(t, path, s, 10001)
	if got := db.Retention(); got != 10001 {
		t.Errorf("Retention() under Retention 10001 = %d, want 10001", got)
	}
	closeDB(t, db)

	before := snapshot(t, filepath.Dir(path))
	o := storeOptions()
	o.Retention = -1
	db, err := bolttable.Open(t.Context(), path, s, o)
	closeIfOpen(t, db)
	wantMisuse(t, "Open", err, "Retention")
	sameTree(t, filepath.Dir(path), before)
}

func TestLogStartIsStored(t *testing.T) {
	t.Run("an empty file", func(t *testing.T) {
		path, s, _ := liveStore(t)
		tr := recordTrim(t, false)
		db := openRetention(t, path, s, 5)
		waitTrim(t, db)
		view(t, db, func(r *bolttable.ReadTx) {
			if rev, err := r.Rev(); err != nil || rev != 0 {
				t.Errorf("Rev = %d (%v), want 0", rev, err)
			}
		})
		wantPage(t, "Since(0) on an empty file", since(t, db, 0, 10), []uint64{}, false)
		if got := tr.seen(); len(got) != 0 {
			t.Errorf("the open of an empty file trimmed %+v, want nothing", got)
		}
	})

	t.Run("the first key moves with the commit's trim", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openRetention(t, path, s, 5)
		commitRows(t, db, users, 3)
		wantPage(t, "Since(0) after the third commit", since(t, db, 0, 10), []uint64{1, 2, 3}, false)
		commitRange(t, db, users, 4, 6)
		wantFull(t, "Since(0) after the sixth commit", since(t, db, 0, 10))
		wantPage(t, "Since(1) after the sixth commit", since(t, db, 1, 10), []uint64{2, 3, 4, 5, 6}, false)
	})

	t.Run("a grown retention keeps every stored entry", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openRetention(t, path, s, 2)
		commitRows(t, db, users, 100)
		closeDB(t, db)
		db = openRetention(t, path, s, 10)
		waitTrim(t, db)
		wantPage(t, "Since(98, 10)", since(t, db, 98, 10), []uint64{99, 100}, false)
		wantFull(t, "Since(97, 10)", since(t, db, 97, 10))
	})

	t.Run("a young file trims nothing at open", func(t *testing.T) {
		path, s, users := liveStore(t)
		db := openSchema(t, path, s)
		commitRows(t, db, users, 3)
		closeDB(t, db)
		tr := recordTrim(t, false)
		db = openRetention(t, path, s, 10)
		waitTrim(t, db)
		if got := tr.seen(); len(got) != 0 {
			t.Errorf("a reopen at head 3 with Retention 10 trimmed %+v, want nothing", got)
		}
		wantPage(t, "Since(0) after the reopen", since(t, db, 0, 10), []uint64{1, 2, 3}, false)
	})
}

func TestRetentionTrimCommitHookNilWithoutTheEngineFails(t *testing.T) {
	path, s, users := liveStore(t)
	db := openRetention(t, path, s, 5)
	commitRows(t, db, users, 6)
	closeDB(t, db)
	restore := bolttable.SetCommitHook(func(func() error) error { return nil })
	t.Cleanup(restore)
	db = openRetention(t, path, s, 2)
	if err := join(t, "the log trim", bolttable.WaitLogTrim, db); !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) || errors.Is(err, bolttable.ErrWriteFenced) {
		t.Fatalf("the trim whose commit the engine never made stopped with %v, want ErrCommit, its outcome known", err)
	}
	restore()
	if err := db.Err(); err != nil {
		t.Errorf("the open's fence after the trim = %v, want none: a known failure fences nothing", err)
	}
	wantPage(t, "Since(1) after the failed trim", since(t, db, 1, 10), []uint64{2, 3, 4, 5, 6}, false)
	// A stamp-only commit on the same open, which logs nothing, so the
	// reopen still trims.
	now := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	stamped := make(chan error, 1)
	go func() {
		stamped <- db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, now); err != nil {
				return err
			}
			_, err := tx.Stamp()
			return err
		})
	}()
	if err := await(t, stamped, "a stamp-only Update after the failed trim"); err != nil {
		t.Fatal(err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if at, ok, err := r.StampHead(); err != nil || !ok || !at.Equal(now) {
			t.Errorf("StampHead after the stamp-only Update = %v, %v, %v; want %v committed", at, ok, err, now)
		}
	})
	closeDB(t, db)
	db = openRetention(t, path, s, 2)
	waitTrim(t, db)
	wantPage(t, "Since(4) after the reopen's trim", since(t, db, 4, 10), []uint64{5, 6}, false)
	wantFull(t, "Since(3) after the reopen's trim", since(t, db, 3, 10))
	if err := returns(t, "the Update", func() error { return db.Update(t.Context(), putRow(users, 9, 1)) }); err != nil {
		t.Errorf("a later Update = %v, want nil", err)
	}
}

// TestRetentionTrimCutAfterAFailedCommitFencesTheOpen ends the trim's
// goroutine in the meta check after its engine commit failed: the
// outcome is unknown, so the open is fenced before the writer is
// released, and the next Update answers the fence at once.
func TestRetentionTrimCutAfterAFailedCommitFencesTheOpen(t *testing.T) {
	path, s, users := liveStore(t)
	db := openRetention(t, path, s, 5)
	commitRows(t, db, users, 6)
	closeDB(t, db)
	var failed, exited atomic.Bool
	restoreCommit := bolttable.SetCommitHook(func(commit func() error) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("the trim's commit failed")
		}
		return commit()
	})
	restoreBegin := bolttable.SetBeginHook(func() error {
		if failed.Load() && exited.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
		return nil
	})
	restore := sync.OnceFunc(func() { restoreBegin(); restoreCommit() })
	t.Cleanup(restore)
	db = openRetention(t, path, s, 2)
	err := join(t, "the log trim", bolttable.WaitLogTrim, db)
	restore()
	if !exited.Load() || !errors.Is(err, bolttable.ErrMaintenanceExit) {
		t.Fatalf("the trim ended with %v (exited %v), want its goroutine ended in the meta check", err, exited.Load())
	}
	// An open's write health starts empty, and the trim may have run before
	// Open returned.
	if r := db.WriteHealth().Record(); !r.Failing || !errors.Is(r.LastErr, bolttable.ErrCommitUnknown) || r.Failures != 1 {
		t.Errorf("the write health = %+v, want one failure recorded, of an unknown commit", r)
	}
	next := make(chan error, 1)
	go func() { next <- db.Update(t.Context(), putRow(users, 9, 1)) }()
	wantFenced(t, "the next Update", await(t, next, "the next Update"))
	if f := fenceOf(t, db); !errors.Is(f.Cause, bolttable.ErrCommitUnknown) {
		t.Errorf("the fence's Cause = %v, want the trim's unknown commit", f.Cause)
	}
}

func TestRetentionTrimRollbackPanicFencesTheOpen(t *testing.T) {
	path, s, users := liveStore(t)
	db := openRetention(t, path, s, 5)
	commitRows(t, db, users, 6)
	closeDB(t, db)
	restoreCommit := bolttable.SetCommitHook(func(func() error) error { return errors.New("the trim's commit failed") })
	restoreRollback := bolttable.SetRollbackPanicFirst()
	restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
	t.Cleanup(restore)
	db = openRetention(t, path, s, 2)
	if err := join(t, "the log trim", bolttable.WaitLogTrim, db); !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrWriteFenced) || !slices.Equal(panicValues(err), []any{"engine rollback"}) {
		t.Fatalf("the trim whose rollback panicked stopped with %v, want ErrCommit joined once with the rollback's *PanicError", err)
	}
	if _, ok := errors.AsType[*bolttable.PanicError](fenceOf(t, db).Cause); !ok {
		t.Errorf("the fence's Cause = %v, want the rollback's *PanicError", fenceOf(t, db).Cause)
	}
	wantFenced(t, "a later Update", returns(t, "the Update", func() error { return db.Update(t.Context(), putRow(users, 9, 1)) }))
	if err := returns(t, "the store's Close", func() error { return db.Close(closeContext(t)) }); !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the fence joined with ErrCloseFailed", err)
	}
	restore()
	closeDB(t, openRetention(t, path, s, 2))
}
