package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// wantStillRunning fails the test unless err is a Close's that ran out of
// time and names each of held, the oldest first.
func wantStillRunning(t *testing.T, err error, held ...string) {
	t.Helper()
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, bolttable.ErrClosed) {
		t.Fatalf("Close = %v, want context.DeadlineExceeded and not ErrClosed", err)
	}
	rest := err.Error()
	for _, h := range held {
		_, after, ok := strings.Cut(rest, h)
		if !ok {
			t.Errorf("Close = %q, want it to name %q in this order", err, held)
			return
		}
		rest = after
	}
}

// TestCloseNamesWhatStillRuns: a Close that runs out of time says what it
// waited for and leaves the store open, and the next one waits for it all.
func TestCloseNamesWhatStillRuns(t *testing.T) {
	var blockCommit atomic.Bool
	inCommit, leave := make(chan struct{}), make(chan struct{})
	var once sync.Once
	o := storeOptions()
	o.OnCommit = func(context.Context, []bolttable.Change) {
		if blockCommit.Load() {
			once.Do(func() { close(inCommit); <-leave })
		}
	}
	db, users := callbackStore(t, o)
	inView := make(chan struct{})
	ended := make(chan error, 3)
	go func() { ended <- viewUntil(t.Context(), db, inView, leave) }()
	<-inView
	blockCommit.Store(true)
	go func() { ended <- db.Update(t.Context(), putRow(users, 2, 2)) }()
	<-inCommit
	batched := make(chan struct{})
	go func() {
		ended <- db.Batch(t.Context(), func(*bolttable.Tx) error { close(batched); <-leave; return nil })
	}()
	<-batched
	wantStillRunning(t, expired(t, db.Close), "View from "+pkgPath+".viewUntil", "Update from "+pkgPath, "commit callback", "Batch from "+pkgPath)
	if err := db.View(t.Context(), viewNothing); err != nil {
		t.Errorf("a View after the expired Close = %v, want admission reopened", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close(closeContext(t)) }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while calls run", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(leave)
	for range 3 {
		if err := await(t, ended, "a call's answer"); err != nil {
			t.Error(err)
		}
	}
	if err := await(t, closed, "Close"); err != nil {
		t.Errorf("Close once the calls ended = %v, want nil", err)
	}
}

// viewUntil holds a View of db from entered, which it closes, to leave.
func viewUntil(ctx context.Context, db *bolttable.DB, entered chan<- struct{}, leave <-chan struct{}) error {
	return db.View(ctx, func(*bolttable.ReadTx) error {
		close(entered)
		<-leave
		return nil
	})
}

// TestCloseBehindAnother blocks the engine's close of one Close: a second
// one names it when it runs out of time, and a call answers ErrClosed at once.
func TestCloseBehindAnother(t *testing.T) {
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
	wantStillRunning(t, expired(t, db.Close), "Close")
	if err := db.View(t.Context(), viewNothing); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("a View during the Close = %v, want ErrClosed", err)
	}
	close(leave)
	noErr(t, <-first)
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
			runChildToEnd(t, "flock", path)
			holdLock(t, path)
		})
	}
}

// TestLockOutlivesTheOpenItBacks: an open under Options.Lock keeps the
// caller's lease from being released while it serves, a Close that expired
// included, and leaves it held afterwards.
func TestLockOutlivesTheOpenItBacks(t *testing.T) {
	path := newStore(t)
	lock := holdLock(t, path)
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
	wantStillRunning(t, expired(t, db.Close), "View")
	stillHeld("after an expired Close")
	close(leave)
	noErr(t, errors.Join(<-viewed, db.Close(closeContext(t))))
	if other, err := bolttable.TryLockPath(path); !errors.Is(err, bolttable.ErrLocked) {
		releaseIfHeld(t, other)
		t.Errorf("TryLockPath after the Close = %v, want ErrLocked until the caller's Release", err)
	}
	for range 2 {
		if err := lock.Release(); err != nil {
			t.Errorf("Release after the Close = %v, want nil", err)
		}
	}
	holdLock(t, path)
}
