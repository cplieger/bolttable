package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// wantDrainError answers err's *DrainError of op, failing the test unless
// err is one matching context.DeadlineExceeded.
func wantDrainError(t *testing.T, err error, op string) *bolttable.DrainError {
	t.Helper()
	de, ok := errors.AsType[*bolttable.DrainError](err)
	if !ok || de.Op != op || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v, want a *DrainError of %s matching context.DeadlineExceeded", err, op)
	}
	return de
}

// holderOf answers de's holder of kind, failing the test when it names none.
func holderOf(t *testing.T, de *bolttable.DrainError, kind bolttable.HolderKind) bolttable.Holder {
	t.Helper()
	for _, h := range de.Holders {
		if h.Kind == kind {
			return h
		}
	}
	t.Errorf("holders %+v name no %s", de.Holders, kind)
	return bolttable.Holder{}
}

func TestDrainNamesHolders(t *testing.T) {
	var blockCommit atomic.Bool
	inCommit, leaveCommit := make(chan struct{}), make(chan struct{})
	var once sync.Once
	o := storeOptions()
	o.OnCommit = func(context.Context, []bolttable.Change) {
		if blockCommit.Load() {
			once.Do(func() { close(inCommit); <-leaveCommit })
		}
	}
	db, users := callbackStore(t, o)
	if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	inScan, leaveScan := make(chan struct{}), make(chan struct{})
	scanned := make(chan error, 1)
	go func() {
		scanned <- db.View(bolttable.WithLabel(t.Context(), "scan"), func(r *bolttable.ReadTx) error {
			return users.Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) {
				close(inScan)
				<-leaveScan
				return false, nil
			})
		})
	}()
	<-inScan
	blockCommit.Store(true)
	written := make(chan error, 1)
	go func() { written <- db.Update(bolttable.WithLabel(t.Context(), "write"), putRow(users, 2, 2)) }()
	<-inCommit
	de := wantDrainError(t, expired(t, db.Close), "close")
	for kind, label := range map[bolttable.HolderKind]string{bolttable.HolderView: "scan", bolttable.HolderUpdate: "write"} {
		if h := holderOf(t, de, kind); h.Label != label || h.Started.Before(start) || h.Started.After(time.Now()) {
			t.Errorf("the %s holder = %+v, want label %q and a start since the test began", kind, h, label)
		}
	}
	holderOf(t, de, bolttable.HolderDelivery)
	if !slices.IsSortedFunc(de.Holders, func(a, b bolttable.Holder) int { return a.Started.Compare(b.Started) }) {
		t.Errorf("holders %+v, want oldest first", de.Holders)
	}
	if err := db.View(t.Context(), viewNothing); err != nil {
		t.Errorf("a View after the expired Close = %v, want admission reopened", err)
	}
	close(leaveScan)
	close(leaveCommit)
	if err := <-scanned; err != nil {
		t.Error(err)
	}
	if err := <-written; err != nil {
		t.Error(err)
	}
	if err := db.Close(closeContext(t)); err != nil {
		t.Errorf("a second Close = %v, want it to proceed", err)
	}
	t.Run("a Close behind another", drainNamesMaintenance)
	t.Run("an unlabelled holder names its caller", func(t *testing.T) {
		db := openStore(t, newStore(t))
		inView, leave := make(chan struct{}), make(chan struct{})
		viewed := make(chan error, 1)
		go func() { viewed <- viewUntil(t.Context(), db, inView, leave) }()
		<-inView
		de := wantDrainError(t, expired(t, db.Close), "close")
		if h := holderOf(t, de, bolttable.HolderView); !strings.Contains(h.Label, "viewUntil") {
			t.Errorf("the unlabelled View's label = %q, want its caller's function name", h.Label)
		}
		close(leave)
		if err := <-viewed; err != nil {
			t.Error(err)
		}
	})
}

// viewUntil holds a View of db from entered, which it closes, to leave.
func viewUntil(ctx context.Context, db *bolttable.DB, entered chan<- struct{}, leave <-chan struct{}) error {
	return db.View(ctx, func(*bolttable.ReadTx) error {
		close(entered)
		<-leave
		return nil
	})
}

// drainNamesMaintenance is TestDrainNamesHolders' arm over a Close whose
// engine close blocks: a Close behind it names a maintenance holder, and a
// call answers ErrClosed at once.
func drainNamesMaintenance(t *testing.T) {
	db := openStore(t, newStore(t))
	closing, leave := make(chan struct{}), make(chan struct{})
	restore := bolttable.SetEngineClose(func(closeEngine func() error) error {
		close(closing)
		<-leave
		return closeEngine()
	})
	t.Cleanup(restore)
	first := make(chan error, 1)
	go func() { first <- db.Close(closeContext(t)) }()
	<-closing
	de := wantDrainError(t, expired(t, db.Close), "close")
	holderOf(t, de, bolttable.HolderMaintenance)
	if err := db.View(t.Context(), viewNothing); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("a View during the Close = %v, want ErrClosed", err)
	}
	close(leave)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	restore()
	if err := db.Close(closeContext(t)); err != nil {
		t.Errorf("Close after the first returned = %v", err)
	}
}

// TestDrainRefusesCallsAtOnce: while a Close waits, every call answers
// ErrClosed at once. The bubble's clock moves only while every goroutine in
// it is durably blocked, so a call that waited for the drain would move it.
func TestDrainRefusesCallsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, users := callbackStore(t, storeOptions())
		inView, leave := make(chan struct{}), make(chan struct{})
		viewed, closed := make(chan error, 1), make(chan error, 1)
		go func() { viewed <- viewUntil(t.Context(), db, inView, leave) }()
		<-inView
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		go func() { closed <- db.Close(ctx) }()
		synctest.Wait()
		start := time.Now()
		_, reported := db.Report(t.Context())
		for call, err := range map[string]error{
			"Update": db.Update(t.Context(), putRow(users, 1, 1)), "Batch": db.Batch(t.Context(), putRow(users, 1, 1)),
			"View": db.View(t.Context(), viewNothing), "Report": reported,
		} {
			if !errors.Is(err, bolttable.ErrClosed) || time.Since(start) != 0 {
				t.Errorf("%s during the drain = %v after %v, want ErrClosed at once", call, err, time.Since(start))
			}
		}
		close(leave)
		if err := errors.Join(<-viewed, <-closed); err != nil {
			t.Error(err)
		}
	})
}

// TestCloseReleasesLockOnEveryPath: whether or not the engine's close
// failed, Close leaves no descriptor, no engine lock and no lease of its own.
func TestCloseReleasesLockOnEveryPath(t *testing.T) {
	for _, failing := range []bool{false, true} {
		t.Run(fmt.Sprintf("engine close failed %v", failing), func(t *testing.T) {
			o := storeOptions()
			if failing {
				o = bolttabletest.WithFaults(o, bolttabletest.Faults{Close: func() error { return errors.New("engine close") }})
			}
			db, _, path := callbackStoreAt(t, o)
			if err := db.Close(closeContext(t)); errors.Is(err, bolttable.ErrCloseFailed) != failing {
				t.Errorf("Close = %v, want ErrCloseFailed %v", err, failing)
			}
			if n := descriptorsOn(t, path); n != 0 {
				t.Errorf("the process holds %d descriptors of the data file after Close", n)
			}
			cmd := exec.CommandContext(watchContext(t), os.Args[0])
			cmd.Env = append(os.Environ(), childEnv+"=flock", childEnv+"_PATH="+path)
			if out, err := cmd.Output(); err != nil || string(out) != "ready\n" {
				t.Errorf("another process's flock of the file answered %q, %v", out, err)
			}
			tryLock(t, path)
		})
	}
}

// TestLockOutlivesTheOpenItBacks: an open under Options.Lock keeps the
// caller's lease from being released while it serves, a Close that expired
// included, and leaves it held afterwards.
func TestLockOutlivesTheOpenItBacks(t *testing.T) {
	path := newStore(t)
	lock := holdLock(t, path, nil)
	o := storeOptions()
	o.Lock = lock
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
	if err != nil {
		t.Fatal(err)
	}
	inView, leave := make(chan struct{}), make(chan struct{})
	viewed := make(chan error, 1)
	go func() { viewed <- viewUntil(t.Context(), db, inView, leave) }()
	<-inView
	stillHeld := func(when string) {
		t.Helper()
		if err := lock.Release(); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Release %s = %v, want ErrMisuse", when, err)
		}
	}
	stillHeld("while the DB serves")
	wantDrainError(t, expired(t, db.Close), "close")
	stillHeld("after an expired Close")
	close(leave)
	if err := errors.Join(<-viewed, db.Close(closeContext(t))); err != nil {
		t.Fatal(err)
	}
	if other, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
		releaseIfHeld(t, other)
		t.Errorf("TryLockPath after the Close = %v, want ErrLocked until the caller's Release", err)
	}
	for range 2 {
		if err := lock.Release(); err != nil {
			t.Errorf("Release after the Close = %v, want nil", err)
		}
	}
	tryLock(t, path)
}

func TestLabelReachesHolders(t *testing.T) {
	db := openStore(t, newStore(t))
	long := strings.Repeat("abcdefgh", 12)
	for _, c := range []struct{ label, want string }{
		{"sync", "sync"}, {long, long[:64]}, {long[:62] + "€tail", long[:62]},
	} {
		ctx := bolttable.WithLabel(t.Context(), c.label)
		var inUpdate, inView []string
		if err := errors.Join(
			db.Update(ctx, func(*bolttable.Tx) error { inUpdate = bolttable.HolderLabels(db); return nil }),
			db.View(ctx, func(*bolttable.ReadTx) error { inView = bolttable.HolderLabels(db); return nil }),
		); err != nil {
			t.Fatal(err)
		}
		if want := []string{c.want}; !slices.Equal(inUpdate, want) || !slices.Equal(inView, want) {
			t.Errorf("label %q: the registry holds %q in an Update and %q in a View, want %q", c.label, inUpdate, inView, want)
		}
	}
}

func TestDrainErrorUnwrapsItsContextError(t *testing.T) {
	err := error(&bolttable.DrainError{Op: "close", Err: context.Canceled})
	if !errors.Is(err, context.Canceled) || errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("%v, want it to match context.Canceled and not ErrClosed", err)
	}
}

func init() {
	typedErrors = append(typedErrors, typedRow{
		name: "DrainError", match: context.DeadlineExceeded, outcome: refused,
		err: &bolttable.DrainError{
			Op:      "close",
			Holders: []bolttable.Holder{{Kind: bolttable.HolderView, Label: "export", Started: time.Unix(1, 0)}},
			Err:     context.DeadlineExceeded,
		},
		parts: []string{"close", "view", "export", context.DeadlineExceeded.Error()},
	})
}
