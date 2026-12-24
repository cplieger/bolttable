package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"go.etcd.io/bbolt"
)

// metaFault is a Faults.AfterMeta that fences every commit while armed,
// and records every attempt BeforeMeta and AfterMeta saw.
type metaFault struct {
	before []bolttabletest.Commit
	after  []bolttabletest.Commit
	mu     sync.Mutex
	armed  atomic.Bool
}

func (f *metaFault) faults() bolttabletest.Faults {
	return bolttabletest.Faults{
		BeforeMeta: func(c bolttabletest.Commit) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.before = append(f.before, c)
		},
		AfterMeta: func(c bolttabletest.Commit) bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.after = append(f.after, c)
			return f.armed.Load()
		},
	}
}

func (f *metaFault) attempts() (before, after []bolttabletest.Commit) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.before), slices.Clone(f.after)
}

// fencedStore creates a store whose commits fence while f is armed, with
// seen recording every change OnCommit receives.
func fencedStore(t *testing.T, f *metaFault, seen *changes) (*bolttable.DB, *bolttable.Table[uint64, row], string) {
	t.Helper()
	o := storeOptions()
	if seen != nil {
		o.OnCommit = seen.onCommit
	}
	return callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
}

// fenceOf answers the text of db's fence, which names its cause, failing the
// test when there is none.
func fenceOf(t *testing.T, db *bolttable.DB) string {
	t.Helper()
	err := db.Err()
	wantFenced(t, "DB.Err", err)
	if err == nil {
		t.FailNow()
	}
	return err.Error()
}

// wantFenceText fails the test unless db's fence says each of parts.
func wantFenceText(t *testing.T, db *bolttable.DB, parts ...string) {
	t.Helper()
	text := fenceOf(t, db)
	for _, p := range append(parts, "open the store again") {
		if !strings.Contains(text, p) {
			t.Errorf("the fence %q does not say %q", text, p)
		}
	}
}

// wantFencedClose closes the fenced db, which must answer the fence alone.
func wantFencedClose(t *testing.T, db *bolttable.DB) {
	t.Helper()
	fence := db.Err()
	if err := db.Close(closeContext(t)); fence == nil || err != fence || errors.Is(err, bolttable.ErrCloseFailed) { //nolint:errorlint // the fence alone, never a chain
		t.Errorf("Close = %v, want the fence %v alone", err, fence)
	}
}

// wantFenced fails the test unless err is a fenced refusal.
func wantFenced(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) {
		t.Errorf("%s = %v, want ErrWriteFenced and neither commit sentinel", what, err)
	}
}

// wantUnknown fails the test unless err answers an unknown commit.
func wantUnknown(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrCommitUnknown) || errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrWriteFenced) {
		t.Errorf("%s = %v, want ErrCommitUnknown and not ErrCommit or ErrWriteFenced", what, err)
	}
}

func TestFenceAfterMetaFailure(t *testing.T) {
	for _, mode := range []string{"Update", "Batch"} {
		t.Run(mode, func(t *testing.T) {
			t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
			var f metaFault
			db, users, _ := fencedStore(t, &f, nil)
			noErr(t, db.Update(t.Context(), putRow(users, 1, 1)))
			if db.Err() != nil {
				t.Fatalf("DB.Err() before any failure = %v, want nil", db.Err())
			}
			f.armed.Store(true)
			if mode == "Update" {
				wantUnknown(t, "the fenced Update", db.Update(t.Context(), putRow(users, 2, 2)))
			} else {
				for i, ch := range joinInOrder(t, db, nil, putRow(users, 2, 2), putRow(users, 3, 3), putRow(users, 4, 4)) {
					wantUnknown(t, "member "+string(rune('0'+i)), await(t, ch, "a fenced member"))
				}
			}
			f.armed.Store(false)
			wantFenceText(t, db, bolttable.ErrCommitUnknown.Error())
			wantFenced(t, "a later Update", db.Update(t.Context(), putRow(users, 9, 9)))
			wantFenced(t, "a later Batch", db.Batch(t.Context(), putRow(users, 9, 9)))
			if !hasRow(t, db, users, 1) || !hasRow(t, db, users, 2) {
				t.Error("a read of the fenced open misses a row on disk")
			}
			n := 0
			if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
				return users.Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) { n++; return true, nil })
			}); err != nil || n == 0 {
				t.Errorf("Scan in the fenced open = %v after %d rows, want rows and nil", err, n)
			}
			if hasRow(t, db, users, 9) {
				t.Error("a refused write stored its row")
			}
		})
	}
}

func TestFenceLatchedBeforeAnyWriter(t *testing.T) {
	t.Run("queued writers and a forming group", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(100, time.Hour))
		var f metaFault
		var seen changes
		db, users, _ := fencedStore(t, &f, &seen)
		inFn, release := make(chan struct{}), make(chan struct{})
		failed := make(chan error, 1)
		f.armed.Store(true)
		go func() {
			failed <- db.Update(t.Context(), func(tx *bolttable.Tx) error {
				close(inFn)
				<-release
				return users.Put(tx, 1, &row{N: 1})
			})
		}()
		await(t, inFn, "the failing commit's fn")
		var queued []<-chan error
		for k := uint64(10); k < 12; k++ {
			ch := make(chan error, 1)
			go func() { ch <- db.Update(t.Context(), putRow(users, k, 1)) }()
			queued = append(queued, ch)
		}
		group := joinInOrder(t, db, nil, putRow(users, 20, 1), putRow(users, 21, 1))
		time.Sleep(20 * time.Millisecond) // let the Updates reach the writer lock
		close(release)
		wantUnknown(t, "the failing commit", await(t, failed, "the failing commit"))
		f.armed.Store(false)
		attempted := servedID(t, db)
		for _, ch := range queued {
			wantFenced(t, "a queued Update", await(t, ch, "a queued Update"))
		}
		for _, ch := range group {
			wantFenced(t, "a forming group's member", await(t, ch, "a forming group's member"))
		}
		if got := servedID(t, db); got != attempted {
			t.Errorf("the engine serves transaction %d after the refusals, want %d: a write committed after the fence", got, attempted)
		}
		if got := seen.all(); len(got) != 0 {
			t.Errorf("OnCommit received %+v, want nothing for an unknown commit and the refusals after it", got)
		}
	})
	t.Run("a writer after the latch while an earlier delivery is held back", func(t *testing.T) {
		var f metaFault
		var order events
		hold, inHold := make(chan struct{}), make(chan struct{})
		o := storeOptions()
		o.OnCommit = func(context.Context, []bolttable.Change) {
			close(inHold)
			<-hold
			order.add("earlier")
		}
		db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
		published := make(chan struct{})
		t.Cleanup(bolttable.SetLatchHook(func() { close(published) }))
		earlier := make(chan error, 1)
		go func() { earlier <- db.Update(t.Context(), putRow(users, 1, 1)) }()
		await(t, inHold, "the earlier commit's blocking OnCommit")
		f.armed.Store(true)
		failed := make(chan error, 1)
		go func() { failed <- db.Update(t.Context(), putRow(users, 2, 1)) }()
		await(t, published, "the published fence")
		f.armed.Store(false)
		waiting := make(chan error, 1)
		go func() {
			err := db.Update(t.Context(), putRow(users, 3, 1))
			order.add("refused")
			waiting <- err
		}()
		ctx, cancel := context.WithCancel(t.Context())
		cancelled := make(chan error, 1)
		go func() { cancelled <- db.Update(ctx, putRow(users, 4, 1)) }()
		select {
		case err := <-waiting:
			t.Fatalf("a writer after the latch answered %v before the earlier delivery ended", err)
		case <-time.After(30 * time.Millisecond):
		}
		cancel()
		if err := await(t, cancelled, "the cancelled waiter"); !errors.Is(err, context.Canceled) {
			t.Errorf("a waiter whose context ended = %v, want context.Canceled", err)
		}
		close(hold)
		if err := await(t, earlier, "the earlier commit"); err != nil {
			t.Errorf("the earlier commit = %v, want nil", err)
		}
		wantUnknown(t, "the failing commit", await(t, failed, "the failing commit"))
		wantFenced(t, "the waiting writer", await(t, waiting, "the waiting writer"))
		if got := order.all(); !slices.Equal(got, []string{"earlier", "refused"}) {
			t.Errorf("order = %v, want the earlier delivery before the refusal", got)
		}
		if hasRow(t, db, users, 3) || hasRow(t, db, users, 4) {
			t.Error("a refused writer stored its row")
		}
	})
}

func TestNoWriteUpdateWhoseRollbackPanicsFails(t *testing.T) {
	db, _ := callbackStore(t, storeOptions())
	var ran atomic.Bool
	restore := bolttable.SetRollbackPanic()
	t.Cleanup(restore)
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		return tx.AfterCommit(func(context.Context) { ran.Store(true) })
	})
	restore()
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrWriteFenced) || !slices.Equal(panicValues(err), []any{"engine rollback"}) {
		t.Errorf("Update = %v, want ErrCommit joined once with the rollback's *PanicError", err)
	}
	wantFenceText(t, db, "panic at ")
	if ran.Load() {
		t.Error("the AfterCommit callback ran after the rollback panicked")
	}
}

// TestFenceKeepsTheFirstCause fails a commit whose rollback panics: the
// rollback's panic fences first, and the commit's own fence cause is
// logged and dropped.
func TestFenceKeepsTheFirstCause(t *testing.T) {
	for _, c := range []struct {
		name    string
		commit  func(func() error) error
		lost    bool // the meta check cannot read the outcome
		want    func(t *testing.T, err error)
		dropped string
	}{
		{
			name:    "an unknown commit",
			commit:  func(func() error) error { return errors.New("remap failed") },
			lost:    true,
			want:    func(t *testing.T, err error) { wantUnknown(t, "the commit", err) },
			dropped: "commit_unknown",
		},
		{
			name:   "a commit the engine did not finish",
			commit: func(func() error) error { panic("engine") },
			want: func(t *testing.T, err error) {
				wantInterrupted(t, "the commit", err, nil)
				if vs := panicValues(err); !sameValues(vs, []any{"engine", "engine rollback"}) {
					t.Errorf("the commit's panics = %v, want the engine's and the rollback's once each", vs)
				}
			},
			dropped: "commit_interrupted",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec, logger := newRecorder()
			o := storeOptions()
			o.Logger = logger
			db, users, path := callbackStoreAt(t, o)
			var lost atomic.Bool
			t.Cleanup(bolttable.SetBeginHook(func() error {
				if lost.Load() {
					return errors.New("no mapping")
				}
				return nil
			}))
			restoreCommit := bolttable.SetCommitHook(func(commit func() error) error {
				lost.Store(c.lost)
				return c.commit(commit)
			})
			t.Cleanup(restoreCommit)
			restoreRollback := bolttable.SetRollbackPanic()
			t.Cleanup(restoreRollback)
			err := db.Update(t.Context(), putRow(users, 1, 1))
			restoreRollback()
			restoreCommit()
			lost.Store(false)
			c.want(t, err)
			wantFenceText(t, db, "again to write: panic at ") // the rollback's, the first cause
			var dropped []string
			for _, r := range rec.all() {
				if r.Message == "bolttable.fence.cause_dropped" {
					dropped = append(dropped, attrs(r)["code"].String())
				}
			}
			if !slices.Equal(dropped, []string{c.dropped}) {
				t.Errorf("cause_dropped lines carry codes %q, want one %s", dropped, c.dropped)
			}
			wantFenced(t, "a later Update", db.Update(t.Context(), putRow(users, 2, 1)))
			if err := db.Close(closeContext(t)); !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
				t.Errorf("Close = %v, want the fence joined with ErrCloseFailed", err)
			}
			reopened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			if err != nil {
				t.Fatalf("Open after the close = %v", err)
			}
			closeDB(t, reopened)
		})
	}
}

func TestFencedCloseIsComplete(t *testing.T) {
	var f metaFault
	db, users, path := fencedStore(t, &f, nil)
	f.armed.Store(true)
	_ = db.Update(t.Context(), putRow(users, 1, 1))
	f.armed.Store(false)
	wantFencedClose(t, db)
	reopened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	if err != nil {
		t.Fatalf("Open after the fenced close = %v, want the lease released", err)
	}
	closeAtEnd(t, reopened)
	if reopened.Err() != nil {
		t.Errorf("the new open's Err = %v, want nil: a new open lifts the fence", reopened.Err())
	}
	if err := reopened.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "after") }); err != nil {
		t.Errorf("a write of the new open = %v, want nil", err)
	}
}

func TestFencedCloseFailure(t *testing.T) {
	closeErr := errors.New("engine close")
	for _, fenced := range []bool{true, false} {
		name := map[bool]string{true: "fenced", false: "unfenced"}[fenced]
		t.Run(name, func(t *testing.T) {
			var f metaFault
			faults := f.faults()
			var asked atomic.Int64
			faults.Close = func() error { asked.Add(1); return closeErr }
			path := filepath.Join(t.TempDir(), "x.db")
			s, users := storeTables(t)
			db, err := createStore(t.Context(), path, s, bolttabletest.WithFaults(storeOptions(), faults), nil)
			if err != nil {
				t.Fatal(err)
			}
			f.armed.Store(fenced)
			_ = db.Update(t.Context(), putRow(users, 1, 1))
			f.armed.Store(false)
			err = db.Close(closeContext(t))
			if !errors.Is(err, bolttable.ErrCloseFailed) || !errors.Is(err, closeErr) || errors.Is(err, bolttable.ErrWriteFenced) != fenced {
				t.Errorf("Close = %v, want ErrCloseFailed over the close fault, and ErrWriteFenced %v", err, fenced)
			}
			if n := asked.Load(); n != 1 {
				t.Errorf("Faults.Close asked %d times, want once", n)
			}
			reopened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			if err != nil {
				t.Fatalf("Open after the failed close = %v, want the file opened as any open does", err)
			}
			closeDB(t, reopened)
		})
	}
}

func TestFaultsSeeEachAttempt(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	var f metaFault
	faults := f.faults()
	asked := 0
	faults.Commit = func(context.Context) error { asked++; return nil }
	db, _ := callbackStore(t, bolttabletest.WithFaults(storeOptions(), faults))
	putA := func(tx *bolttable.Tx) error { return put(tx, "a") }
	noErr(t, errors.Join(db.Update(t.Context(), putA), db.Update(t.Context(), noWrite)))
	for _, ch := range joinInOrder(t, db, nil, putA, putA) {
		noErr(t, await(t, ch, "a member"))
	}
	want := []bolttabletest.Commit{{N: 1}, {N: 2}}
	if before, after := f.attempts(); !slices.Equal(before, want) || !slices.Equal(after, want) || asked != 4 {
		t.Errorf("BeforeMeta saw %v, AfterMeta %v and Commit was asked %d times; want %v twice and once per run", before, after, asked, want)
	}
}

// commitKey marks the run a commit fault selects.
type commitKey struct{}

func TestCommitFaultNeverFences(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	hookErr := errors.New("commit fault")
	var selected atomic.Int64
	faults := bolttabletest.Faults{Commit: func(ctx context.Context) error {
		if ctx.Value(commitKey{}) != nil && selected.Add(1) == 1 {
			return hookErr
		}
		return nil
	}}
	db, users := callbackStore(t, bolttabletest.WithFaults(storeOptions(), faults))
	bad := context.WithValue(t.Context(), commitKey{}, true)
	err := db.Update(bad, putRow(users, 1, 1))
	if !errors.Is(err, bolttable.ErrCommit) || !errors.Is(err, hookErr) || errors.Is(err, bolttable.ErrCommitUnknown) {
		t.Errorf("an Update the fault selects = %v, want ErrCommit over the hook's error and not ErrCommitUnknown", err)
	}
	if hasRow(t, db, users, 1) {
		t.Error("the failed run stored its row")
	}
	if err := db.Err(); errors.Is(err, bolttable.ErrWriteFenced) {
		t.Errorf("DB.Err() = %v, want no fence", err)
	}
	if err := db.Update(t.Context(), putRow(users, 2, 1)); err != nil {
		t.Errorf("the next Update = %v, want nil", err)
	}
	selected.Store(0)
	chs := joinInOrder(t, db, []context.Context{nil, bad, nil}, putRow(users, 3, 1), putRow(users, 4, 1), putRow(users, 5, 1))
	allCommit(t, chs)
	if n := selected.Load(); n != 2 {
		t.Errorf("the selected member was asked %d times, want 2", n)
	}
	for k := uint64(3); k <= 5; k++ {
		if !hasRow(t, db, users, k) {
			t.Errorf("row %d missing", k)
		}
	}
}

func init() {
	childActions["commit-interrupted-after-spill"] = commitInterruptedAfterSpill
	storedBytesCases = append(storedBytesCases, storedBytesCase{name: "the fence after a marked panic in the engine", run: func(t *testing.T, marker string, logger *slog.Logger) error {
		o := storeOptions()
		o.Logger = logger
		db, users := callbackStore(t, o)
		t.Cleanup(bolttable.SetCommitHook(func(func() error) error { panic("page " + marker) }))
		err := db.Update(t.Context(), putRow(users, 1, 1))
		fenceOf(t, db)
		return errors.Join(err, db.Err())
	}})
}

// interruptions end the engine's Commit before it finishes; want is the
// sentinel the answer matches beside ErrCommit, nil for the *PanicError.
var interruptions = []struct {
	name string
	hook func(func() error) error
	want error
}{
	{"a panic", func(func() error) error { panic("engine") }, nil},
	{"a memory fault", func(func() error) error { memoryFault(); return nil }, bolttable.ErrReadFault},
}

// wantInterrupted fails the test unless err answers a commit the engine
// did not finish.
func wantInterrupted(t *testing.T, what string, err, want error) {
	t.Helper()
	_, panicked := errors.AsType[*bolttable.PanicError](err)
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) || (want == nil && !panicked) || (want != nil && !errors.Is(err, want)) {
		t.Errorf("%s = %v, want ErrCommit with the interruption and not ErrCommitUnknown", what, err)
	}
}

// reopenWrites fails the test unless a write after closing the fenced db
// and opening path again commits and strands no page.
func reopenWrites(t *testing.T, db *bolttable.DB, write func(*bolttable.Tx) error, path string) {
	t.Helper()
	wantFencedClose(t, db)
	again := openStore(t, path)
	if err := again.Update(t.Context(), write); err != nil {
		t.Fatalf("an Update after the reopen = %v", err)
	}
	closeDB(t, again)
	wantNoStrandedPage(t, path)
}

func TestInterruptedCommitFencesWrites(t *testing.T) {
	putY := func(tx *bolttable.Tx) error { return put(tx, "y") }
	for _, in := range interruptions {
		t.Run("an Update's commit, "+in.name, func(t *testing.T) {
			path := newStore(t)
			db := openStore(t, path)
			restore := bolttable.SetCommitHook(in.hook)
			t.Cleanup(restore)
			wantInterrupted(t, "the Update", db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") }), in.want)
			restore()
			wantFenced(t, "the next Update", db.Update(t.Context(), putY))
			wantFenceText(t, db, bolttable.ErrCommit.Error())
			if stored(t, db, "x") || stored(t, db, "y") {
				t.Error("the interrupted commit or the fenced Update stored its key")
			}
			reopenWrites(t, db, putY, path)
		})
		t.Run("a Batch attempt's commit, "+in.name, func(t *testing.T) {
			t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
			path := newStore(t)
			db := openStore(t, path)
			restore := bolttable.SetCommitHook(in.hook)
			t.Cleanup(restore)
			for i, ch := range joinInOrder(t, db, nil, func(tx *bolttable.Tx) error { return put(tx, "a") }, func(tx *bolttable.Tx) error { return put(tx, "b") }) {
				wantInterrupted(t, fmt.Sprintf("member %d", i), await(t, ch, "a member"), in.want)
			}
			restore()
			wantFenced(t, "the next Update", db.Update(t.Context(), putY))
			reopenWrites(t, db, putY, path)
		})
	}
	t.Run("a returned commit error fences nothing", func(t *testing.T) {
		db := openStore(t, newStore(t))
		restore := bolttable.SetCommitHook(func(func() error) error { return errors.New("the commit failed") })
		t.Cleanup(restore)
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") }); !errors.Is(err, bolttable.ErrCommit) {
			t.Errorf("the Update = %v, want ErrCommit", err)
		}
		restore()
		if err := db.Update(t.Context(), putY); err != nil || db.Err() != nil {
			t.Errorf("the next Update = %v with the fence %v, want nil and no fence", err, db.Err())
		}
	})
}

// growPanics is an engine logger that panics where bbolt v1.5.1's Commit
// reports a failed grow (tx.go, Commit): after the commit took pages from
// the free list and before its own rollback reloads that list.
type growPanics struct{ bbolt.Logger }

func (l growPanics) Errorf(format string, v ...any) {
	if strings.HasPrefix(format, "growing db size failed") {
		panic("engine grow")
	}
	l.Logger.Errorf(format, v...)
}

func quietEngineLogger() bbolt.Logger {
	return &bbolt.DefaultLogger{Logger: log.New(io.Discard, "", 0)}
}

// reusablePages answers the engine's free and pending pages, which a
// commit may take.
func reusablePages(e *bbolt.DB) int {
	st := e.Stats()
	return st.FreePageN + st.PendingPageN
}

// strandsWithoutFence proves the fixture on a bare engine at path, opened
// with the store's engine options: a commit that takes reusable pages and
// then panics at the failed grow, rolled back through the public Rollback,
// leaves pages that a later commit's freelist misses.
func strandsWithoutFence(path string) error {
	e, err := bbolt.Open(path, 0o600, &bbolt.Options{
		Logger: growPanics{quietEngineLogger()}, PreLoadFreelist: true, FreelistType: bbolt.FreelistMapType, InitialMmapSize: 1 << 30,
	})
	if err != nil {
		return err
	}
	if err := e.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("seed"), make([]byte, 64<<10))
	}); err != nil {
		return err
	}
	if err := e.Update(func(tx *bbolt.Tx) error { return tx.Bucket([]byte("b")).Put([]byte("seed"), []byte("s")) }); err != nil {
		return err
	}
	before := reusablePages(e)
	size, lift, err := limitToSize(path)
	if err != nil {
		return err
	}
	tx, err := e.Begin(true)
	if err != nil {
		return err
	}
	if err := tx.Bucket([]byte("b")).Put([]byte("big"), make([]byte, size+1<<20)); err != nil {
		return err
	}
	pe := panicValue(func() { _ = tx.Commit() })
	_ = tx.Rollback()
	if err := lift(); err != nil {
		return err
	}
	if pe != "engine grow" {
		return fmt.Errorf("the bare engine's commit panicked with %v, want the failed grow's", pe)
	}
	if after := reusablePages(e); after >= before {
		return fmt.Errorf("the bare engine's interrupted commit took no reusable page: %d before, %d after", before, after)
	}
	if err := e.Update(func(tx *bbolt.Tx) error { return tx.Bucket([]byte("b")).Put([]byte("y"), []byte("y")) }); err != nil {
		return err
	}
	if err := e.Close(); err != nil {
		return err
	}
	errs, err := engineCheck(path)
	if err != nil {
		return err
	}
	if len(errs) == 0 {
		return errors.New("the bare engine's write after the interrupted commit stranded no page: the fixture proves nothing")
	}
	return nil
}

// commitInterruptedAfterSpill runs in a child process: strandsWithoutFence
// on a bare engine, then the same commit on the store at path, which must
// answer ErrCommit with the panic and fence the open. The parent reopens
// path and checks that a write strands no page.
func commitInterruptedAfterSpill(path string) error {
	if err := strandsWithoutFence(filepath.Join(filepath.Dir(path), "bare.db")); err != nil {
		return err
	}
	var e *bbolt.DB
	restore := bolttable.SetEngineOpen(func(p string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
		o.Logger = growPanics{quietEngineLogger()}
		db, err := bbolt.Open(p, mode, o)
		e = db
		return db, err
	})
	defer restore()
	ctx := context.Background()
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	db, err := bolttable.Open(ctx, path, s, storeOptions())
	if err != nil {
		return err
	}
	for _, v := range [][]byte{make([]byte, 64<<10), []byte("s")} {
		if err := db.Update(ctx, func(tx *bolttable.Tx) error { return bolttable.TxPut(tx, []byte("seed"), v) }); err != nil {
			return err
		}
	}
	before := reusablePages(e)
	size, lift, err := limitToSize(path)
	if err != nil {
		return err
	}
	err = db.Update(ctx, func(tx *bolttable.Tx) error { return bolttable.TxPut(tx, []byte("big"), make([]byte, size+1<<20)) })
	if lerr := lift(); lerr != nil {
		return lerr
	}
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) || !slices.Contains(panicValues(err), any("engine grow")) {
		return fmt.Errorf("the commit interrupted after it took pages = %v, want ErrCommit with the engine's panic", err)
	}
	if after := reusablePages(e); after >= before {
		return fmt.Errorf("the interrupted commit took no reusable page: %d before, %d after", before, after)
	}
	if err := db.Update(ctx, func(tx *bolttable.Tx) error { return bolttable.TxPut(tx, []byte("y"), []byte("y")) }); !errors.Is(err, bolttable.ErrWriteFenced) {
		return fmt.Errorf("the next Update = %v, want ErrWriteFenced", err)
	}
	if err := db.Close(ctx); !errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, bolttable.ErrCloseFailed) {
		return fmt.Errorf("Close = %v, want the fence alone", err)
	}
	return nil
}

func TestInterruptedCommitThatTookPagesStrandsNone(t *testing.T) {
	path := newStore(t)
	runChildToEnd(t, "commit-interrupted-after-spill", path)
	db := openStore(t, path)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "y") }); err != nil {
		t.Fatalf("an Update after the reopen = %v", err)
	}
	closeDB(t, db)
	wantNoStrandedPage(t, path)
}
