package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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

// fenceOf answers the *WriteFenceError db.Err holds, failing the test when
// it holds none.
func fenceOf(t *testing.T, db *bolttable.DB) *bolttable.WriteFenceError {
	t.Helper()
	fe, ok := errors.AsType[*bolttable.WriteFenceError](db.Err())
	if !ok {
		t.Fatalf("DB.Err() = %v, want a *WriteFenceError", db.Err())
	}
	return fe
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
			if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
				t.Fatal(err)
			}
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
			fe := fenceOf(t, db)
			if !errors.Is(fe.Cause, bolttable.ErrCommitUnknown) {
				t.Errorf("the fence's Cause = %v, want ErrCommitUnknown", fe.Cause)
			}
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
		var order events
		o := storeOptions()
		o.OnCommit = func(ctx context.Context, c bolttable.Change) {
			if c.Reserved != nil && c.Reserved.Kind == bolttable.ReservedGap {
				order.add("gap")
			}
			seen.onCommit(ctx, c)
		}
		db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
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
			go func() {
				err := db.Update(t.Context(), putRow(users, k, 1))
				order.add("refused")
				ch <- err
			}()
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
		if got := order.all(); len(got) == 0 || got[0] != "gap" {
			t.Errorf("order = %v, want the gap change before any refused writer returned", got)
		}
	})
	t.Run("a writer admitted between latch steps 2 and 3", func(t *testing.T) {
		var f metaFault
		var order events
		o := storeOptions()
		o.OnCommit = func(context.Context, bolttable.Change) { order.add("gap") }
		db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
		atBarrier, open := make(chan struct{}), make(chan struct{})
		t.Cleanup(bolttable.SetLatchHook(func(step int) {
			if step == 2 {
				close(atBarrier)
				<-open
			}
		}))
		f.armed.Store(true)
		failed := make(chan error, 1)
		go func() { failed <- db.Update(t.Context(), putRow(users, 1, 1)) }()
		await(t, atBarrier, "the latch barrier")
		f.armed.Store(false)
		late := make(chan error, 1)
		go func() {
			err := db.Update(t.Context(), putRow(users, 2, 1))
			order.add("refused")
			late <- err
		}()
		select {
		case err := <-late:
			t.Fatalf("a writer admitted at the barrier answered %v before the fence was published", err)
		case <-time.After(30 * time.Millisecond):
		}
		close(open)
		wantUnknown(t, "the failing commit", await(t, failed, "the failing commit"))
		wantFenced(t, "the writer admitted at the barrier", await(t, late, "the writer admitted at the barrier"))
		if got := order.all(); !slices.Equal(got, []string{"gap", "refused"}) {
			t.Errorf("order = %v, want the gap change before the refusal", got)
		}
	})
	t.Run("a writer after the latch while the gap delivery is held back", func(t *testing.T) {
		var f metaFault
		var order events
		hold, inHold := make(chan struct{}), make(chan struct{})
		var first atomic.Bool
		o := storeOptions()
		o.OnCommit = func(_ context.Context, c bolttable.Change) {
			if first.CompareAndSwap(false, true) {
				close(inHold)
				<-hold
				return
			}
			if c.Reserved != nil && c.Reserved.Kind == bolttable.ReservedGap {
				order.add("gap")
			}
		}
		db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
		published := make(chan struct{})
		t.Cleanup(bolttable.SetLatchHook(func(step int) {
			if step == 3 {
				close(published)
			}
		}))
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
			t.Fatalf("a writer after the latch answered %v before the gap change", err)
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
		if got := order.all(); !slices.Equal(got, []string{"gap", "refused"}) {
			t.Errorf("order = %v, want the gap change before the refusal", got)
		}
		if hasRow(t, db, users, 3) || hasRow(t, db, users, 4) {
			t.Error("a refused writer stored its row")
		}
	})
}

func TestFenceErrorTypes(t *testing.T) {
	var f metaFault
	db, users, _ := fencedStore(t, &f, nil)
	f.armed.Store(true)
	_ = db.Update(t.Context(), putRow(users, 1, 1))
	fe := fenceOf(t, db)
	contract := &bolttable.ContractError{}
	for name, err := range map[string]error{"alone": fe, "joined": errors.Join(contract, fe)} {
		t.Run(name, func(t *testing.T) {
			if !errors.Is(err, bolttable.ErrWriteFenced) {
				t.Error("errors.Is(ErrWriteFenced) = false")
			}
			for _, s := range []error{bolttable.ErrNewerBuild, bolttable.ErrCommit, bolttable.ErrCommitUnknown, bolttable.ErrClosed} {
				if name == "joined" && s == bolttable.ErrNewerBuild {
					continue // the *ContractError's own sentinel
				}
				if errors.Is(err, s) {
					t.Errorf("errors.Is(%v) = true, want false", s)
				}
			}
			if got, ok := errors.AsType[*bolttable.WriteFenceError](err); !ok || got != fe {
				t.Errorf("errors.As finds %v, want the open's fence", got)
			}
			if name == "joined" {
				if got, ok := errors.AsType[*bolttable.ContractError](err); !ok || got != contract {
					t.Errorf("errors.As finds %v, want the *ContractError", got)
				}
			}
		})
	}
}

func TestFenceIdentity(t *testing.T) {
	t.Run("Live.Err", liveErrIsTheOpensFence)
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	var f metaFault
	db, users, _ := fencedStore(t, &f, nil)
	before := time.Now()
	f.armed.Store(true)
	labels := []string{"first", "second", "third"}
	var ctxs []context.Context
	for _, l := range labels {
		ctxs = append(ctxs, bolttable.WithLabel(t.Context(), l))
	}
	for _, ch := range joinInOrder(t, db, ctxs, putRow(users, 1, 1), putRow(users, 2, 1), putRow(users, 3, 1)) {
		wantUnknown(t, "a member", await(t, ch, "a member"))
	}
	fe := fenceOf(t, db)
	wantFenced(t, "the fence", fe)
	if errors.Is(fe, bolttable.ErrClosed) {
		t.Error("the fence matches ErrClosed")
	}
	if !errors.Is(fe.Cause, bolttable.ErrCommitUnknown) || errors.Is(fe.Cause, bolttable.ErrCommit) {
		t.Errorf("Cause = %v, want ErrCommitUnknown and not ErrCommit", fe.Cause)
	}
	if !slices.Equal(fe.Labels, labels) {
		t.Errorf("Labels = %q, want %q in join order", fe.Labels, labels)
	}
	if fe.At.Before(before) || fe.At.After(time.Now()) {
		t.Errorf("At = %v, want the latch's time", fe.At)
	}
	if class, ok := bolttable.OutageClass(fe); !ok || class != unwritable {
		t.Errorf("OutageClass = %v, %v; want unwritable", class, ok)
	}
	if fenceOf(t, db) != fe {
		t.Error("DB.Err answers another fence value at a second call")
	}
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
	if _, ok := errors.AsType[*bolttable.PanicError](fenceOf(t, db).Cause); !ok {
		t.Errorf("the fence's Cause = %v, want the rollback's *PanicError", fenceOf(t, db).Cause)
	}
	if got := bolttable.WriteOutcome(err); got != bolttable.OutcomeWriteFault {
		t.Errorf("WriteOutcome = %v, want OutcomeWriteFault", got)
	}
	if ran.Load() {
		t.Error("the AfterCommit callback ran after the rollback panicked")
	}
}

// An engine panic's error Value is projected like the engine's errors:
// its errno stays, its path does not, and the trace is kept.
func TestEnginePanicHoldsNoPath(t *testing.T) {
	planted := &fs.PathError{Op: "write", Path: "/srv/secret/x.db", Err: syscall.EIO}
	for _, c := range []struct {
		arm   func() (restore func())
		name  string
		write bool
	}{
		{func() func() { return bolttable.SetCommitHook(func(func() error) error { panic(planted) }) }, "the engine commit", true},
		{func() func() { return bolttable.SetRollbackPanicWith(planted) }, "the engine rollback", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			db, users := callbackStore(t, storeOptions())
			restore := c.arm()
			t.Cleanup(restore)
			err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
				if c.write {
					return users.Put(tx, 1, &row{N: 1})
				}
				return nil
			})
			restore()
			pe, ok := errors.AsType[*bolttable.PanicError](err)
			if !ok {
				t.Fatalf("Update = %v, want the engine's *PanicError", err)
			}
			v, isErr := pe.Value.(error)
			if !isErr || !errors.Is(v, syscall.EIO) || strings.Contains(fmt.Sprintf("%v %#v", v, v), "/srv") || pe.Trace == "" {
				t.Errorf("Value = %#v, Trace %q; want EIO without the path, and a trace", pe.Value, pe.Trace)
			}
		})
	}
}

func TestFenceFromRollbackPanic(t *testing.T) {
	db, users, path := callbackStoreAt(t, storeOptions())
	appErr := errors.New("app")
	restore := bolttable.SetRollbackPanic()
	t.Cleanup(restore)
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		_ = users.Put(tx, 1, &row{N: 1})
		return appErr
	})
	restore()
	if !errors.Is(err, appErr) {
		t.Errorf("the call whose rollback panicked = %v, want its own error", err)
	}
	fe := fenceOf(t, db)
	if _, ok := errors.AsType[*bolttable.PanicError](fe.Cause); !ok {
		t.Errorf("the fence's Cause = %v, want the rollback's *PanicError", fe.Cause)
	}
	wantFenced(t, "a later Update", db.Update(t.Context(), putRow(users, 2, 1)))
	cerr := make(chan error, 1)
	go func() { cerr <- db.Close(closeContext(t)) }()
	err = await(t, cerr, "Close after a rollback panic")
	if !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the fence joined with ErrCloseFailed", err)
	}
	reopened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	if err != nil {
		t.Fatalf("an open after the rollback panic's Close = %v, want the lease and the engine lock released", err)
	}
	closeDB(t, reopened)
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
			fe := fenceOf(t, db)
			if pe, ok := errors.AsType[*bolttable.PanicError](fe.Cause); !ok || pe.Value != "engine rollback" {
				t.Errorf("the fence's Cause = %v, want the rollback's *PanicError, the first cause", fe.Cause)
			}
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
	fe := fenceOf(t, db)
	err := db.Close(closeContext(t))
	if got, ok := err.(*bolttable.WriteFenceError); !ok || got != fe { //nolint:errorlint // the fence alone is the answer, never a chain
		t.Fatalf("Close of a fenced open = %v, want the *WriteFenceError alone", err)
	}
	if errors.Is(err, bolttable.ErrCloseFailed) {
		t.Error("a completed fenced close matches ErrCloseFailed")
	}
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
			db, err := bolttable.Create(t.Context(), path, s, bolttabletest.WithFaults(storeOptions(), faults), nil)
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
	t.Run("Live.Reopen", fencedCloseFailureLive)
}

// extendedSchema is the tests' store schema with one more table,
// app.extra, so an open of a store created under the store schema writes
// its commit point.
func extendedSchema(t *testing.T) *bolttable.Schema {
	t.Helper()
	s, err := bolttable.NewSchema("app")
	if err != nil {
		t.Fatal(err)
	}
	app, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"})
	if err != nil {
		t.Fatal(err)
	}
	cache, err := s.Namespace("cache", bolttable.NamespaceOptions{ID: "cache", Clearable: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []struct {
		ns     *bolttable.Namespace
		prefix byte
		name   string
		id     string
	}{{app, 'u', "users", "app.users"}, {app, 'e', "extra", "app.extra"}} {
		if _, err := bolttable.DefineTable(d.ns, d.prefix, d.name, bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: d.id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := bolttable.DefineTable(cache, 'p', "pages", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "cache.pages"}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestOpenFencedByItsOwnCommit(t *testing.T) {
	path := newStore(t)
	var f metaFault
	f.armed.Store(true)
	db, err := bolttable.Open(t.Context(), path, extendedSchema(t), bolttabletest.WithFaults(storeOptions(), f.faults()))
	if db != nil {
		_ = db.Close(closeContext(t))
	}
	wantUnknown(t, "an open whose commit point is unknown", err)
	if db != nil {
		t.Error("the fenced open answered a *DB")
	}
	if _, after := f.attempts(); len(after) != 1 || !after[0].Library || after[0].N != 1 {
		t.Errorf("AfterMeta saw %+v, want the commit point as attempt 1 of a library transaction", after)
	}
	t.Run("its engine close failing", func(t *testing.T) {
		closeErr := errors.New("engine close")
		faults := f.faults()
		faults.Close = func() error { return closeErr }
		db, err := bolttable.Open(t.Context(), newStore(t), extendedSchema(t), bolttabletest.WithFaults(storeOptions(), faults))
		if db != nil {
			_ = db.Close(closeContext(t))
		}
		wantUnknown(t, "the open", err)
		if !errors.Is(err, bolttable.ErrCloseFailed) || !errors.Is(err, closeErr) {
			t.Errorf("the open = %v, want ErrCommitUnknown joined with ErrCloseFailed over the close fault", err)
		}
	})
	reopened, err := bolttable.Open(t.Context(), path, extendedSchema(t), storeOptions())
	if err != nil {
		t.Fatalf("the next open = %v, want the lease released", err)
	}
	closeDB(t, reopened)
}

func TestFaultsDescribeEachAttempt(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	path := newStore(t)
	var f metaFault
	faults := f.faults()
	asked := 0
	faults.Commit = func(context.Context) error { asked++; return nil }
	db, err := bolttable.Open(t.Context(), path, extendedSchema(t), bolttabletest.WithFaults(storeOptions(), faults))
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	if asked != 0 {
		t.Errorf("Faults.Commit asked %d times by the open, want 0: library transactions never ask it", asked)
	}
	if err := db.Update(bolttable.WithLabel(t.Context(), "solo"), func(tx *bolttable.Tx) error { return put(tx, "a") }); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(*bolttable.Tx) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctxs := []context.Context{bolttable.WithLabel(t.Context(), "m1"), bolttable.WithLabel(t.Context(), "m2")}
	for _, ch := range joinInOrder(t, db, ctxs, func(tx *bolttable.Tx) error { return put(tx, "b") }, func(tx *bolttable.Tx) error { return put(tx, "c") }) {
		if err := await(t, ch, "a member"); err != nil {
			t.Fatal(err)
		}
	}
	want := []bolttabletest.Commit{
		{N: 1, Library: true},
		{N: 2, Labels: []string{"solo"}},
		{N: 3, Labels: []string{"m1", "m2"}},
	}
	before, after := f.attempts()
	for name, got := range map[string][]bolttabletest.Commit{"BeforeMeta": before, "AfterMeta": after} {
		if len(got) != len(want) {
			t.Fatalf("%s saw %+v, want %+v", name, got, want)
		}
		for i := range want {
			if got[i].N != want[i].N || got[i].Library != want[i].Library || (!want[i].Library && !slices.Equal(got[i].Labels, want[i].Labels)) {
				t.Errorf("%s attempt %d = %+v, want %+v", name, i, got[i], want[i])
			}
		}
	}
	if asked != 4 {
		t.Errorf("Faults.Commit asked %d times, want 4: once per run, the no-op run included", asked)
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
	if db.Err() != nil {
		t.Errorf("DB.Err() = %v, want nil: a commit fault never fences", db.Err())
	}
	if err := db.Update(t.Context(), putRow(users, 2, 1)); err != nil {
		t.Errorf("the next Update = %v, want nil", err)
	}
	selected.Store(0)
	chs := joinInOrder(t, db, []context.Context{nil, bad, nil}, putRow(users, 3, 1), putRow(users, 4, 1), putRow(users, 5, 1))
	for i, ch := range chs {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v, want nil: the selected run runs alone and is asked again", i, err)
		}
	}
	if n := selected.Load(); n != 2 {
		t.Errorf("the selected member was asked %d times, want 2", n)
	}
	for k := uint64(3); k <= 5; k++ {
		if !hasRow(t, db, users, k) {
			t.Errorf("row %d missing", k)
		}
	}
}

func TestGapChangeShape(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	var f metaFault
	var seen changes
	type valueKey struct{}
	var gapCtx context.Context
	var mu sync.Mutex
	o := storeOptions()
	o.OnCommit = func(ctx context.Context, c bolttable.Change) {
		mu.Lock()
		if c.Reserved != nil {
			gapCtx = ctx
		}
		mu.Unlock()
		seen.onCommit(ctx, c)
	}
	db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
	if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	ctx := context.WithValue(t.Context(), valueKey{}, "caller")
	var afters atomic.Int64
	count := func(context.Context) { afters.Add(1) }
	for _, ch := range joinInOrder(t, db, []context.Context{ctx, ctx, ctx}, afterCommit(users, 2, count), afterCommit(users, 3, count), afterCommit(users, 4, count)) {
		wantUnknown(t, "a member", await(t, ch, "a member"))
	}
	if n := afters.Load(); n != 0 {
		t.Errorf("%d AfterCommit functions of the unknown commit ran, want none", n)
	}
	got := seen.all()
	if len(got) != 2 {
		t.Fatalf("OnCommit received %+v, want the first change and one gap change", got)
	}
	gap := got[1]
	if gap.Reserved == nil || gap.Reserved.Kind != bolttable.ReservedGap || gap.Rev != 2 || gap.Reserved.Through != 4 {
		t.Errorf("the gap change = %+v (Reserved %+v), want ReservedGap from 2 through 4", gap, gap.Reserved)
	}
	if len(gap.Subjects) != 0 || len(gap.Marks) != 0 {
		t.Errorf("the gap change carries subjects %v and marks %v, want none", gap.Subjects, gap.Marks)
	}
	mu.Lock()
	defer mu.Unlock()
	if gapCtx == nil || gapCtx.Value(valueKey{}) != nil {
		t.Error("the gap change's context carries a caller's value, want only the delivery marker")
	}
	if err := db.Update(gapCtx, putRow(users, 9, 1)); !errors.Is(err, bolttable.ErrReentrant) {
		t.Errorf("a write from the gap change's context = %v, want ErrReentrant", err)
	}
	p := since(t, db, 1, 10)
	wantPage(t, "Since(1) in the fenced open", p, []uint64{2, 3, 4}, false)
	for i, c := range p.Changes {
		if len(c.Subjects) != 1 {
			t.Fatalf("Since's revision %d = %+v, want one subject", c.Rev, c)
		}
		if k, err := users.Key(c.Subjects[0]); c.Reserved != nil || err != nil || k != uint64(i)+2 {
			t.Errorf("Since's revision %d = %+v, want the app commit of key %d", c.Rev, c, i+2)
		}
	}
}

func init() {
	childActions["commit-interrupted-after-spill"] = commitInterruptedAfterSpill
	commitUnknownCases = append(commitUnknownCases,
		commitUnknownCase{name: "a known commit failure", unknown: false, err: func(t *testing.T) error {
			db, users := callbackStore(t, storeOptions())
			restore := bolttable.SetCommitHook(func(func() error) error { return errors.New("before the meta write") })
			defer restore()
			return db.Update(t.Context(), putRow(users, 1, 1))
		}},
		commitUnknownCase{name: "Faults.AfterMeta", unknown: true, err: func(t *testing.T) error {
			var f metaFault
			db, users, _ := fencedStore(t, &f, nil)
			f.armed.Store(true)
			return db.Update(t.Context(), putRow(users, 1, 1))
		}},
	)
	diagnosticsCases = append(diagnosticsCases, diagnosticsCase{"WriteFenceError", func(t *testing.T) ([]error, []string) {
		rec, logger := newRecorder()
		var f metaFault
		o := storeOptions()
		o.Logger = logger
		db, users, _ := callbackStoreAt(t, bolttabletest.WithFaults(o, f.faults()))
		f.armed.Store(true)
		err := db.Update(bolttable.WithLabel(t.Context(), "op"), func(tx *bolttable.Tx) error {
			return bolttable.TxPut(tx, []byte(storedMarker), []byte(storedMarker))
		})
		fenced := db.Update(t.Context(), putRow(users, 2, 1))
		fe := fenceOf(t, db)
		if !errors.Is(fe.Cause, bolttable.ErrCommitUnknown) {
			t.Errorf("errors.Is(Cause, ErrCommitUnknown) = false for %v", fe.Cause)
		}
		var logged []string
		for _, r := range rec.all() {
			for _, v := range attrs(r) {
				logged = append(logged, v.String())
			}
		}
		return []error{err, fenced, fe, fe.Cause}, logged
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

// wantInterruptedFence fails the test unless a commit the engine did not
// finish fenced db's writes with labels.
func wantInterruptedFence(t *testing.T, db *bolttable.DB, write func(*bolttable.Tx) error, labels []string) {
	t.Helper()
	wantFenced(t, "the next Update", returns(t, "the Update", func() error { return db.Update(t.Context(), write) }))
	fe := fenceOf(t, db)
	if !errors.Is(fe.Cause, bolttable.ErrCommit) || errors.Is(fe.Cause, bolttable.ErrCommitUnknown) || !slices.Equal(fe.Labels, labels) {
		t.Errorf("the fence = Cause %v, Labels %q; want ErrCommit and %q", fe.Cause, fe.Labels, labels)
	}
}

// reopenWrites fails the test unless a write after closing the fenced db
// and opening path again commits and strands no page.
func reopenWrites(t *testing.T, db *bolttable.DB, reopen func() *bolttable.DB, write func(*bolttable.Tx) error, path string) {
	t.Helper()
	if err := returns(t, "the store's Close", func() error { return db.Close(closeContext(t)) }); !errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the fence alone", err)
	}
	again := reopen()
	if err := returns(t, "the Update", func() error { return again.Update(t.Context(), write) }); err != nil {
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
			ctx := bolttable.WithLabel(t.Context(), "interrupted")
			wantInterrupted(t, "the Update", db.Update(ctx, func(tx *bolttable.Tx) error { return put(tx, "x") }), in.want)
			restore()
			wantInterruptedFence(t, db, putY, []string{"interrupted"})
			if stored(t, db, "x") || stored(t, db, "y") {
				t.Error("the interrupted commit or the fenced Update stored its key")
			}
			reopenWrites(t, db, func() *bolttable.DB { return openStore(t, path) }, putY, path)
		})
		t.Run("a Batch attempt's commit, "+in.name, func(t *testing.T) {
			t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
			path := newStore(t)
			db := openStore(t, path)
			restore := bolttable.SetCommitHook(in.hook)
			t.Cleanup(restore)
			ctxs := []context.Context{bolttable.WithLabel(t.Context(), "first"), bolttable.WithLabel(t.Context(), "second")}
			for i, ch := range joinInOrder(t, db, ctxs, func(tx *bolttable.Tx) error { return put(tx, "a") }, func(tx *bolttable.Tx) error { return put(tx, "b") }) {
				wantInterrupted(t, fmt.Sprintf("member %d", i), await(t, ch, "a member"), in.want)
			}
			restore()
			wantInterruptedFence(t, db, putY, []string{"first", "second"})
			reopenWrites(t, db, func() *bolttable.DB { return openStore(t, path) }, putY, path)
		})
		t.Run("the log trim's commit, "+in.name, func(t *testing.T) {
			path, s, users := liveStore(t)
			db := openRetention(t, path, s, 5)
			commitRows(t, db, users, 6)
			closeDB(t, db)
			restore := sync.OnceFunc(bolttable.SetCommitHook(in.hook))
			restoreAfterClose(t, &db, restore)
			db = openRetention(t, path, s, 2)
			err := join(t, "the log trim", bolttable.WaitLogTrim, db)
			restore()
			wantInterrupted(t, "the log trim", err, in.want)
			wantInterruptedFence(t, db, putRow(users, 9, 1), nil)
			reopenWrites(t, db, func() *bolttable.DB { return openRetention(t, path, s, 2) }, putRow(users, 9, 1), path)
		})
		t.Run("the retired area's commit, "+in.name, func(t *testing.T) {
			s, users, pages := faultSchema(t, false)
			path := newStore(t)
			var armed atomic.Bool
			restoreCommit := bolttable.SetCommitHook(func(commit func() error) error {
				if armed.Load() {
					return in.hook(commit)
				}
				return commit()
			})
			restore := sync.OnceFunc(restoreCommit)
			var db *bolttable.DB
			restoreAfterClose(t, &db, restore)
			o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(step bolttabletest.UpgradeStep) error {
				if step.Kind == bolttabletest.StepRetiredChunk {
					armed.Store(true)
				}
				return nil
			}})
			db, err := bolttable.Open(t.Context(), path, s, o)
			if err != nil {
				t.Fatal(err)
			}
			closeAtEnd(t, db)
			if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: 1}) }); err != nil {
				t.Fatal(err)
			}
			if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				if err := tx.Clear(pages); err != nil {
					return err
				}
				return ackAll(tx)
			}); err != nil {
				t.Fatal(err)
			}
			err = join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db)
			restore()
			wantInterrupted(t, "the retired area's deletion", err, in.want)
			wantInterruptedFence(t, db, putRow(users, 9, 1), nil)
			reopenWrites(t, db, func() *bolttable.DB { return openFault(t, path, s, 0) }, putRow(users, 9, 1), path)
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

// TestInterruptedCommitFenceWaitsForTheEarlierDelivery holds an earlier
// commit's delivery while the next commit is interrupted inside the engine.
func TestInterruptedCommitFenceWaitsForTheEarlierDelivery(t *testing.T) {
	var seen changes
	hold, inHold := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	o := storeOptions()
	o.OnCommit = func(ctx context.Context, c bolttable.Change) {
		if first.CompareAndSwap(false, true) {
			close(inHold)
			<-hold
		}
		seen.onCommit(ctx, c)
	}
	db, users, path := callbackStoreAt(t, o)
	earlier := make(chan error, 1)
	go func() { earlier <- db.Update(t.Context(), putRow(users, 1, 1)) }()
	await(t, inHold, "the earlier commit's blocking OnCommit")
	published := make(chan struct{})
	t.Cleanup(bolttable.SetLatchHook(func(step int) {
		if step == 3 {
			close(published)
		}
	}))
	restore := bolttable.SetCommitHook(func(func() error) error { panic("engine") })
	t.Cleanup(restore)
	failed := make(chan error, 1)
	go func() { failed <- db.Update(t.Context(), putRow(users, 2, 1)) }()
	await(t, published, "the published fence")
	restore()
	waiting := make(chan error, 1)
	go func() { waiting <- db.Update(t.Context(), putRow(users, 3, 1)) }()
	select {
	case err := <-failed:
		t.Fatalf("the interrupted commit answered %v before the earlier delivery ended", err)
	case err := <-waiting:
		t.Fatalf("a fenced writer answered %v before the earlier delivery ended", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(hold)
	if err := await(t, earlier, "the earlier commit"); err != nil {
		t.Errorf("the earlier commit = %v, want nil", err)
	}
	wantInterrupted(t, "the interrupted commit", await(t, failed, "the interrupted commit"), nil)
	wantFenced(t, "the fenced writer", await(t, waiting, "the fenced writer"))
	got := seen.all()
	if len(got) != 1 || got[0].Reserved != nil {
		t.Fatalf("OnCommit received %+v, want the earlier commit's change alone and no gap", got)
	}
	if err := db.Close(closeContext(t)); !errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the fence alone", err)
	}
	var after changes
	o.OnCommit = after.onCommit
	s, users := storeTables(t)
	again, err := bolttable.Open(t.Context(), path, s, o)
	if err != nil {
		t.Fatal(err)
	}
	if err := again.Update(t.Context(), putRow(users, 4, 1)); err != nil {
		t.Fatalf("an Update after the reopen = %v", err)
	}
	closeDB(t, again)
	if revs := after.revs(); !slices.Equal(revs, []uint64{got[0].Rev + 1}) {
		t.Errorf("the write after the reopen took revisions %v, want %d, the one the interrupted commit never stored", revs, got[0].Rev+1)
	}
	wantNoStrandedPage(t, path)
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

// limitToSize limits the process's file size to path's size, which it
// answers.
func limitToSize(path string) (size int64, lift func() error, err error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, nil, err
	}
	lift, err = limitFileSize(fi.Size())
	return fi.Size(), lift, err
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
	pe := catchPanic(func() { _ = tx.Commit() })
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

// catchPanic runs f and answers the value it panicked with, nil for none.
func catchPanic(f func()) (v any) {
	defer func() { v = recover() }()
	f()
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
	fe, ok := errors.AsType[*bolttable.WriteFenceError](db.Err())
	if !ok || !errors.Is(fe.Cause, bolttable.ErrCommit) || errors.Is(fe.Cause, bolttable.ErrCommitUnknown) {
		return fmt.Errorf("the open's fence = %v, want one caused by the interrupted commit", db.Err())
	}
	if err := db.Update(ctx, func(tx *bolttable.Tx) error { return bolttable.TxPut(tx, []byte("y"), []byte("y")) }); !errors.Is(err, bolttable.ErrWriteFenced) {
		return fmt.Errorf("the next Update = %v, want ErrWriteFenced", err)
	}
	closeCtx, cancel := context.WithTimeout(ctx, waitLimit())
	defer cancel()
	if err := db.Close(closeCtx); !errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, bolttable.ErrCloseFailed) {
		return fmt.Errorf("Close = %v, want the fence alone", err)
	}
	holdUntilStdinCloses()
	return nil
}

func TestInterruptedCommitThatTookPagesStrandsNone(t *testing.T) {
	path := newStore(t)
	startChild(t, "commit-interrupted-after-spill", path)
	db := openStore(t, path)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "y") }); err != nil {
		t.Fatalf("an Update after the reopen = %v", err)
	}
	closeDB(t, db)
	wantNoStrandedPage(t, path)
}

func TestFenceLatchExitMakesTheFormingGroupDue(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(10, time.Hour))
	var f metaFault
	db, users, _ := fencedStore(t, &f, nil)
	forming := joinInOrder(t, db, nil, putRow(users, 1, 1))[0]
	var once sync.Once
	t.Cleanup(bolttable.SetLatchHook(func(step int) {
		if step == 3 {
			once.Do(runtime.Goexit)
		}
	}))
	f.armed.Store(true)
	exitsUnanswered(t, "the Update", func() { _ = db.Update(t.Context(), putRow(users, 2, 1)) })
	wantFenced(t, "the forming member", await(t, forming, "the forming member: the latch left its group forming"))
}

func TestRollbackPanicWithTheGoexitValueIsAPanic(t *testing.T) {
	db, _ := callbackStore(t, storeOptions())
	t.Cleanup(bolttable.SetRollbackPanicWith(bolttable.Goexit{}))
	var ran atomic.Bool
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tx.AfterCommit(func(context.Context) { ran.Store(true) }) })
	if !errors.Is(err, bolttable.ErrCommit) || !slices.Equal(panicValues(err), []any{bolttable.Goexit{}}) {
		t.Errorf("Update = %v, want ErrCommit joined with the rollback's panic, whose value is Goexit", err)
	}
	if ran.Load() {
		t.Error("the AfterCommit of a transaction whose rollback panicked ran")
	}
}
