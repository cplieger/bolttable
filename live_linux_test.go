package bolttable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// hookSecret is text a failing hook's error or panic carries, which no
// answer of the handle may show.
const hookSecret = "hook-secret-text"

// liveStore creates a store of the tests' store schema, closes the DB
// Create answered, and answers its path, schema and users table.
func liveStore(t *testing.T) (string, *bolttable.Schema, *bolttable.Table[uint64, row]) {
	t.Helper()
	s, users := storeTables(t)
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), path, s, storeOptions(), nil) })
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path, s, users
}

// newLive is NewLive of path under o, closed when the test ends.
func newLive(t *testing.T, path string, s *bolttable.Schema, o bolttable.Options) *bolttable.Live {
	t.Helper()
	l, err := bolttable.NewLive(t.Context(), path, s, o)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, l)
	return l
}

// openLive is a Live over a new store under o, opened.
func openLive(t *testing.T, o bolttable.Options) (*bolttable.Live, *bolttable.Table[uint64, row]) {
	t.Helper()
	path, s, users := liveStore(t)
	l := newLive(t, path, s, o)
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	return l, users
}

// hookLog records each hook run's cause and epoch.
type hookLog struct {
	runs []bolttable.Report
	mu   sync.Mutex
}

func (h *hookLog) hook(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs = append(h.runs, r)
	return nil
}

func (h *hookLog) all() []bolttable.Report {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]bolttable.Report(nil), h.runs...)
}

func mustOnOpen(t *testing.T, l *bolttable.Live, fn func(context.Context, *bolttable.DB, bolttable.Report) error) {
	t.Helper()
	if err := l.OnOpen(fn); err != nil {
		t.Fatal(err)
	}
}

func TestLiveServesItsOpen(t *testing.T) {
	l, users := openLive(t, storeOptions())
	if err := l.Update(t.Context(), putRow(users, 1, 7)); err != nil {
		t.Fatal(err)
	}
	if err := l.Batch(t.Context(), putRow(users, 2, 8)); err != nil {
		t.Fatal(err)
	}
	var got row
	if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, ok, err := users.Get(r, 1)
		if ok {
			got = v
		}
		return err
	}); err != nil || got.N != 7 {
		t.Errorf("View = %v with row %+v, want row 1 holding 7", err, got)
	}
	if l.Err() != nil {
		t.Errorf("Err() = %v on an open handle, want nil", l.Err())
	}
	if l.Epoch() == ([16]byte{}) {
		t.Error("Epoch() is zero on an open handle")
	}
}

func TestLivePath(t *testing.T) {
	path, s, _ := liveStore(t)
	o := storeOptions()
	o.Name = "accounts"
	l := newLive(t, path, s, o)
	check := func(when string) {
		t.Helper()
		if l.Path() != path || l.Name() != "accounts" {
			t.Errorf("%s: Path() = %q, Name() = %q; want %q and accounts", when, l.Path(), l.Name(), path)
		}
	}
	check("before the first open")
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	check("while open")
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	check("after a reopen")
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	check("after Close")
}

func TestLiveOpensItsLeasedPath(t *testing.T) {
	path, s, users := liveStore(t)
	t.Chdir(filepath.Dir(path))
	l := newLive(t, filepath.Base(path), s, storeOptions())
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Update(t.Context(), putRow(users, 1, 7)); err != nil {
		t.Fatal(err)
	}
	elsewhere := filepath.Join(t.TempDir(), ".other.bolttable")
	if err := os.Mkdir(elsewhere, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(elsewhere)
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatalf("Reopen after a chdir into a private directory's name = %v, want the leased file reopened", err)
	}
	var got row
	if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, ok, err := users.Get(r, 1)
		if ok {
			got = v
		}
		return err
	}); err != nil || got.N != 7 {
		t.Errorf("View after the reopen = %v with row %+v, want the leased file's row 1 holding 7", err, got)
	}
	if l.Path() != filepath.Base(path) {
		t.Errorf("Path() = %q, want the given %q", l.Path(), filepath.Base(path))
	}
}

func TestLiveAfterCloseWithAnEndedContext(t *testing.T) {
	l, _ := openLive(t, storeOptions())
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	ended, cancel := context.WithTimeout(t.Context(), time.Hour)
	cancel()
	for i := range 100 {
		if err := l.Close(ended); err != nil {
			t.Fatalf("a second Close with an ended context = %v on try %d, want nil", err, i)
		}
		if err := l.Reopen(ended); !errors.Is(err, bolttable.ErrClosed) {
			t.Fatalf("Reopen after Close with an ended context = %v on try %d, want ErrClosed", err, i)
		}
		if err := l.Open(ended); !errors.Is(err, bolttable.ErrClosed) {
			t.Fatalf("Open after Close with an ended context = %v on try %d, want ErrClosed", err, i)
		}
	}
}

func TestOnOpenRegistration(t *testing.T) {
	path, s, _ := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	if err := l.OnOpen(nil); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("OnOpen(nil) = %v, want ErrMisuse", err)
	}
	var h hookLog
	mustOnOpen(t, l, h.hook)
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.OnOpen(h.hook); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("OnOpen after the first open = %v, want ErrMisuse", err)
	}
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if n := len(h.all()); n != 2 {
		t.Errorf("the hook ran %d times, want once per open and the late one never", n)
	}
}

// TestHookWritesAreAdmitted: an OnOpen hook's write through its db with
// the hook's context commits before any call of the handle is admitted.
func TestHookWritesAreAdmitted(t *testing.T) {
	path, s, users := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	mustOnOpen(t, l, func(ctx context.Context, db *bolttable.DB, _ bolttable.Report) error {
		if err := l.View(t.Context(), viewNothing); !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("a call of the handle during the hook = %v, want ErrClosed", err)
		}
		return db.Update(ctx, putRow(users, 1, 9))
	})
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	var got row
	if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, _, err := users.Get(r, 1)
		got = v
		return err
	}); err != nil || got.N != 9 {
		t.Errorf("after the open the hook's row = %+v (%v), want 9", got, err)
	}
}

func TestReopenCauses(t *testing.T) {
	path, s, users := liveStore(t)
	var f metaFault
	l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), f.faults()))
	if err := l.Reopen(closeContext(t)); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Reopen of a never-opened handle = %v, want ErrMisuse", err)
	}
	var h hookLog
	mustOnOpen(t, l, h.hook)
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Open(t.Context()); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Open of an open handle = %v, want ErrMisuse", err)
	}
	f.armed.Store(true)
	wantUnknown(t, "the fenced write", l.Update(t.Context(), putRow(users, 1, 1)))
	f.armed.Store(false)
	if !errors.Is(l.Err(), bolttable.ErrWriteFenced) {
		t.Fatalf("Err() = %v after the fence, want ErrWriteFenced", l.Err())
	}
	first := l.Epoch()
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatalf("Reopen of a fenced handle = %v, want the fence lifted", err)
	}
	if l.Err() != nil {
		t.Errorf("Err() = %v after the reopen, want nil", l.Err())
	}
	if err := l.Update(t.Context(), putRow(users, 2, 2)); err != nil {
		t.Errorf("a write after the reopen = %v, want it committed", err)
	}
	runs := h.all()
	if len(runs) != 2 || runs[0].Cause != bolttable.OpenStart || runs[1].Cause != bolttable.OpenReopen {
		t.Fatalf("hook reports %+v, want OpenStart then OpenReopen", runs)
	}
	if runs[0].Epoch != first || runs[1].Epoch == first || runs[1].Epoch != l.Epoch() {
		t.Errorf("hook epochs %x, %x with Epoch() %x then %x; want the reopen's new epoch", runs[0].Epoch, runs[1].Epoch, first, l.Epoch())
	}
}

func TestFailedHookClosesHandle(t *testing.T) {
	for _, how := range []string{"error", "panic"} {
		t.Run(how, func(t *testing.T) {
			path, s, users := liveStore(t)
			l := newLive(t, path, s, storeOptions())
			var ran [2]atomic.Int64
			var failing atomic.Bool
			failing.Store(true)
			mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error { ran[0].Add(1); return nil })
			mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
				ran[1].Add(1)
				if failing.Load() {
					if how == "panic" {
						panic("hook " + hookSecret)
					}
					return errors.New("hook " + hookSecret)
				}
				return nil
			})
			err := l.Open(t.Context())
			ce, ok := errors.AsType[*bolttable.CallbackError](err)
			if !ok || ce.Kind != bolttable.CallbackOpen || !strings.Contains(ce.Name, "1") {
				t.Fatalf("Open = %v, want a *CallbackError of kind open naming hook 1", err)
			}
			if !errors.Is(l.Err(), bolttable.ErrCallback) {
				t.Errorf("Err() = %v, want the *CallbackError", l.Err())
			}
			call := l.View(t.Context(), viewNothing)
			if !errors.Is(call, bolttable.ErrClosed) || errors.Is(call, bolttable.ErrCallback) {
				t.Errorf("View on the closed handle = %v, want ErrClosed and not ErrCallback", call)
			}
			failing.Store(false)
			if err := l.Reopen(closeContext(t)); err != nil {
				t.Fatalf("Reopen after the failed hook = %v", err)
			}
			if ran[0].Load() != 2 || ran[1].Load() != 2 {
				t.Errorf("hooks ran %d and %d times, want every hook again at the reopen", ran[0].Load(), ran[1].Load())
			}
			if err := l.Update(t.Context(), putRow(users, 1, 1)); err != nil {
				t.Errorf("a write after the reopen = %v, want it admitted", err)
			}
		})
	}
}

// TestHookGoexitClosesHandle: a hook that ends its goroutine through
// runtime.Goexit leaves the handle closed with Err a *CallbackError of
// kind open over a *PanicError, the open closed, and a Reopen serves.
func TestHookGoexitClosesHandle(t *testing.T) {
	path, s, users := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	var exiting atomic.Bool
	exiting.Store(true)
	mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
		if exiting.Load() {
			runtime.Goexit()
		}
		return nil
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = l.Open(t.Context())
	}()
	<-done
	ce, ok := errors.AsType[*bolttable.CallbackError](l.Err())
	if _, isPanic := errors.AsType[*bolttable.PanicError](l.Err()); !ok || ce.Kind != bolttable.CallbackOpen || !isPanic {
		t.Fatalf("Err() = %v, want a *CallbackError of kind open over a *PanicError", l.Err())
	}
	if n := descriptorsOn(t, path); n != 0 {
		t.Errorf("%d descriptors of the data file after the hook's Goexit, want none", n)
	}
	exiting.Store(false)
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatalf("Reopen after the Goexit = %v", err)
	}
	if err := l.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Errorf("a write after the reopen = %v", err)
	}
}

func TestFailedHookCleanupWithoutDeadline(t *testing.T) {
	path, s, _ := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	var failing atomic.Bool
	failing.Store(true)
	mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
		if failing.Load() {
			return errors.New("hook failed")
		}
		return nil
	})
	if err := l.Open(context.Background()); !errors.Is(err, bolttable.ErrCallback) {
		t.Fatalf("Open = %v, want the *CallbackError", err)
	}
	failing.Store(false)
	if err := l.Open(context.Background()); err != nil {
		t.Errorf("a second Open = %v, want the file opened again", err)
	}
}

func TestLiveOpenNeverCreates(t *testing.T) {
	_, s, _ := liveStore(t)
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.db")
	l, err := bolttable.NewLive(t.Context(), missing, s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	err = l.Open(t.Context())
	fe, ok := errors.AsType[*bolttable.FileError](err)
	if !ok || fe.Check != bolttable.FileData || !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Open of a missing file = %v, want a FileData *FileError matching fs.ErrNotExist", err)
	}
	if l.Err() == nil {
		t.Error("Err() is nil after the failed open")
	}
	if _, err := os.Stat(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the open made %s (%v)", missing, err)
	}
	empty := filepath.Join(dir, "empty.db")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	le := newLive(t, empty, s, storeOptions())
	if err := le.Open(t.Context()); !errors.Is(err, bolttable.ErrInvalidFile) || le.Err() == nil {
		t.Errorf("Open of a zero-length file = %v with Err() %v, want ErrInvalidFile and Err set", err, le.Err())
	}
	if fi, err := os.Stat(empty); err != nil || fi.Size() != 0 {
		t.Errorf("the zero-length file after the open: %v, %v", fi, err)
	}
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	db, err := bolttable.Create(t.Context(), missing, s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	fresh := newLive(t, missing, s, storeOptions())
	var h hookLog
	mustOnOpen(t, fresh, h.hook)
	if err := fresh.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if runs := h.all(); len(runs) != 1 || runs[0].Cause != bolttable.OpenStart {
		t.Errorf("hook reports %+v, want one OpenStart", runs)
	}
}

func TestStateChecksUnderSlot(t *testing.T) {
	t.Run("a Reopen queued behind Close", func(t *testing.T) {
		l, _ := openLive(t, storeOptions())
		pinned, release, err := l.Pin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		_ = pinned
		queued := make(chan struct{})
		restore := bolttable.SetSlotWaitHook(func(op string) {
			if op == "reopen" {
				close(queued)
			}
		})
		defer restore()
		closed := make(chan error, 1)
		go func() { closed <- l.Close(closeContext(t)) }()
		waitDraining(t, l)
		reopened := make(chan error, 1)
		go func() { reopened <- l.Reopen(closeContext(t)) }()
		<-queued
		release()
		if err := <-closed; err != nil {
			t.Fatalf("Close = %v", err)
		}
		if err := <-reopened; !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("the queued Reopen = %v, want ErrClosed", err)
		}
	})
	t.Run("two concurrent Opens", func(t *testing.T) {
		path, s, _ := liveStore(t)
		l := newLive(t, path, s, storeOptions())
		inHook, proceed := make(chan struct{}), make(chan struct{})
		var once sync.Once
		mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
			once.Do(func() { close(inHook); <-proceed })
			return nil
		})
		queued := make(chan struct{})
		restore := bolttable.SetSlotWaitHook(func(op string) {
			if op == "open" {
				select {
				case <-inHook:
					close(queued)
				default:
				}
			}
		})
		defer restore()
		first := make(chan error, 1)
		go func() { first <- l.Open(t.Context()) }()
		<-inHook
		second := make(chan error, 1)
		go func() { second <- l.Open(t.Context()) }()
		<-queued
		close(proceed)
		if err := <-first; err != nil {
			t.Fatalf("the first Open = %v", err)
		}
		if err := <-second; !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("the second Open = %v, want ErrMisuse", err)
		}
	})
}

// childFlocksOnce fails the test unless a child process takes the data
// file's flock(LOCK_EX|LOCK_NB) on path, which it releases as it exits.
func childFlocksOnce(t *testing.T, path string) {
	t.Helper()
	cmd := exec.CommandContext(watchContext(t), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=flock", childEnv+"_PATH="+path)
	out, err := cmd.Output()
	if err != nil || string(out) != "ready\n" {
		t.Errorf("the child's flock of %s answered %q, %v", path, out, err)
	}
}

// waitDraining waits until h's admission is closed for a drain, so a
// call answers ErrClosed.
func waitDraining(t *testing.T, h viewer) {
	t.Helper()
	ctx := watchContext(t)
	eventually(t, "the handle closing admission", func() bool {
		return errors.Is(returns(t, "the View", func() error { return h.View(ctx, viewNothing) }), bolttable.ErrClosed)
	})
}

func TestLockReleaseAfterLiveClose(t *testing.T) {
	path, s, _ := liveStore(t)
	lock, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	o := storeOptions()
	o.Lock = lock
	l, err := bolttable.NewLive(t.Context(), path, s, o)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := lock.Release(); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Release before Close = %v, want ErrMisuse", err)
	}
	_, release, err := l.Pin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := errors.AsType[*bolttable.DrainError](expired(t, l.Close)); !ok {
		t.Error("Close with a held pin did not answer a *DrainError")
	}
	if err := lock.Release(); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Release after the expired Close = %v, want ErrMisuse", err)
	}
	release()
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if other, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
		if other != nil {
			_ = other.Release()
		}
		t.Errorf("TryLockPath after the terminal Close = %v, want ErrLocked until the caller's Release", err)
	}
	if err := lock.Release(); err != nil {
		t.Errorf("the first Release after the terminal Close = %v, want nil", err)
	}
	other, err := bolttable.TryLockPath(path, nil)
	if err != nil {
		t.Errorf("TryLockPath after the Release = %v, want the lease", err)
	} else {
		_ = other.Release()
	}
	if err := lock.Release(); err != nil {
		t.Errorf("a second Release = %v, want nil", err)
	}
}

func TestCloseReleasesLockOnEveryPath(t *testing.T) {
	for _, failing := range []bool{false, true} {
		name := map[bool]string{false: "engine close succeeded", true: "engine close failed"}[failing]
		t.Run(name, func(t *testing.T) {
			path, s, _ := liveStore(t)
			o := storeOptions()
			if failing {
				o = bolttabletest.WithFaults(o, bolttabletest.Faults{Close: func() error { return errors.New("engine close") }})
			}
			l := newLive(t, path, s, o)
			if err := l.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			err := l.Close(closeContext(t))
			if errors.Is(err, bolttable.ErrCloseFailed) != failing {
				t.Errorf("Close = %v, want ErrCloseFailed %v", err, failing)
			}
			if n := descriptorsOn(t, path); n != 0 {
				t.Errorf("the process holds %d descriptors of the data file after Close", n)
			}
			childFlocksOnce(t, path)
			other, err := bolttable.TryLockPath(path, nil)
			if err != nil {
				t.Errorf("TryLockPath after Close = %v, want the lease released", err)
			} else {
				_ = other.Release()
			}
		})
	}
}

func TestFailedEngineCloseReopens(t *testing.T) {
	for _, fenced := range []bool{false, true} {
		name := map[bool]string{false: "unfenced", true: "fenced"}[fenced]
		t.Run(name, func(t *testing.T) {
			path, s, users := liveStore(t)
			var f metaFault
			var failClose atomic.Bool
			faults := f.faults()
			faults.Close = func() error {
				if failClose.Load() {
					return errors.New("engine close")
				}
				return nil
			}
			l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), faults))
			var h hookLog
			mustOnOpen(t, l, h.hook)
			if err := l.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			if fenced {
				f.armed.Store(true)
				_ = l.Update(t.Context(), putRow(users, 1, 1))
				f.armed.Store(false)
			}
			failClose.Store(true)
			err := l.Reopen(closeContext(t))
			failClose.Store(false)
			if !errors.Is(err, bolttable.ErrCloseFailed) || errors.Is(err, bolttable.ErrWriteFenced) != fenced {
				t.Fatalf("Reopen = %v, want ErrCloseFailed, and ErrWriteFenced %v", err, fenced)
			}
			if l.Err() == nil || !errors.Is(l.View(t.Context(), viewNothing), bolttable.ErrClosed) {
				t.Errorf("after the failed close Err() = %v, want it set and calls closed", l.Err())
			}
			if n := descriptorsOn(t, path); n != 0 {
				t.Errorf("%d descriptors of the data file after the failed close, want none", n)
			}
			childFlocksOnce(t, path)
			if err := l.Reopen(closeContext(t)); err != nil {
				t.Fatalf("the next Reopen = %v", err)
			}
			if n := len(h.all()); n != 2 {
				t.Errorf("the hook ran %d times, want again at the reopen", n)
			}
			if err := l.Update(t.Context(), putRow(users, 2, 2)); err != nil {
				t.Errorf("a write after the reopen = %v, want an unfenced open", err)
			}
			if n := descriptorsOn(t, path); n != 1 {
				t.Errorf("%d descriptors of the data file after the reopen, want one", n)
			}
		})
	}
}

func TestAdmissionStates(t *testing.T) {
	// The bubble's clock moves only while every goroutine in it is durably
	// blocked, so a call that waited for the drain would move it.
	t.Run("during a reopen's drain", func(t *testing.T) {
		bubble(t, func(t *testing.T) {
			l, users := openLive(t, storeOptions())
			_, held, err := l.Pin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			hold := sync.OnceFunc(held)
			defer hold()
			reopened := make(chan error, 1)
			rctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			go func() { reopened <- l.Reopen(rctx) }()
			synctest.Wait()
			start := time.Now()
			if err := l.Update(t.Context(), putRow(users, 1, 1)); !errors.Is(err, bolttable.ErrClosed) || time.Since(start) != 0 {
				t.Errorf("Update during the drain = %v after %v, want ErrClosed at once", err, time.Since(start))
			}
			if _, rel, err := l.Pin(t.Context()); !errors.Is(err, bolttable.ErrClosed) || time.Since(start) != 0 {
				t.Errorf("Pin during the drain = %v after %v, want ErrClosed at once", err, time.Since(start))
				if err == nil {
					rel()
				}
			}
			hold()
			if err := await(t, reopened, "the Reopen"); err != nil {
				t.Fatal(err)
			}
			if err := l.Update(t.Context(), putRow(users, 2, 2)); err != nil {
				t.Errorf("Update after the reopen = %v, want it committed on the new open", err)
			}
		})
	})
	// errDuring answers Err read inside a Reopen's hook, or in a Close as it
	// releases the lease, on an open fenced or not, and Err before the call.
	errDuring := func(t *testing.T, call string, fenced bool) (during, before error) {
		t.Helper()
		path, s, users := liveStore(t)
		var f metaFault
		l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), f.faults()))
		mustOnOpen(t, l, func(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
			if r.Cause == bolttable.OpenReopen {
				during = l.Err()
			}
			return nil
		})
		if err := l.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		if fenced {
			f.armed.Store(true)
			_ = l.Update(t.Context(), putRow(users, 1, 1))
			f.armed.Store(false)
		}
		before = l.Err()
		if call == "reopen" {
			if err := l.Reopen(closeContext(t)); err != nil {
				t.Fatal(err)
			}
			return during, before
		}
		t.Cleanup(bolttable.SetCloseLeaseHook(func() { during = l.Err() }))
		_ = l.Close(closeContext(t))
		return during, before
	}
	for _, call := range []string{"reopen", "close"} {
		t.Run("Err during a "+call, func(t *testing.T) {
			if during, _ := errDuring(t, call, false); during != nil {
				t.Errorf("Err() during the %s of an unfenced open = %v, want nil", call, during)
			}
			during, before := errDuring(t, call, true)
			if _, ok := errors.AsType[*bolttable.WriteFenceError](before); !ok || during != before {
				t.Errorf("Err() during the %s of a fenced open = %v, want its *WriteFenceError %v", call, during, before)
			}
		})
	}
	t.Run("closed by an unclassed hook error", func(t *testing.T) {
		path, s, _ := liveStore(t)
		l := newLive(t, path, s, storeOptions())
		mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
			return errors.New("hook " + hookSecret)
		})
		_ = l.Open(t.Context())
		err := l.View(t.Context(), viewNothing)
		ce, ok := errors.AsType[*bolttable.ClosedError](err)
		if !ok || ce.Class != bolttable.ClassUnreadable || strings.Contains(err.Error(), hookSecret) {
			t.Errorf("View = %v, want a *ClosedError of class unreadable with no hook text", err)
		}
		if _, ok := errors.AsType[*bolttable.CallbackError](l.Err()); !ok {
			t.Errorf("Err() = %v, want the *CallbackError", l.Err())
		}
	})
}

func TestReportIsCurrent(t *testing.T) {
	path, s, _ := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	if _, err := l.Report(t.Context()); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("Report before the first open = %v, want a *ClosedError", err)
	}
	var h hookLog
	mustOnOpen(t, l, h.hook)
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	r, err := l.Report(t.Context())
	if err != nil || r.Cause != bolttable.OpenStart || r.Epoch != l.Epoch() {
		t.Errorf("Report = %+v, %v; want cause start and the open's epoch", r, err)
	}
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	r, err = l.Report(t.Context())
	runs := h.all()
	if err != nil || r.Cause != bolttable.OpenReopen || r.Epoch != l.Epoch() || runs[0].Epoch == r.Epoch {
		t.Errorf("Report after the reopen = %+v, %v; want cause reopen and its new epoch, the first hook's report kept", r, err)
	}
}

func TestDBReportNamesItsOpen(t *testing.T) {
	db := openStore(t, newStore(t))
	r, err := db.Report(t.Context())
	if err != nil || r.Cause != bolttable.OpenStart || r.Epoch != db.Epoch() || r.Epoch == ([16]byte{}) {
		t.Errorf("DB.Report = %+v, %v; want cause start and the open's nonzero epoch", r, err)
	}
	other := openStore(t, newStore(t))
	if other.Epoch() == db.Epoch() {
		t.Error("two opens drew one epoch")
	}
	path := newStore(t)
	var epochs [][16]byte
	for range 2 {
		ro, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		epochs = append(epochs, ro.Epoch())
		if err := ro.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
	}
	if epochs[0] == epochs[1] || epochs[0] == ([16]byte{}) {
		t.Errorf("two read-only opens drew epochs %x and %x, want two nonzero different ones", epochs[0], epochs[1])
	}
}

// liveWriteHealthAcrossReopen is TestWriteHealthCommitOrder's Live arm:
// one value for the Live's life, its order kept across a reopen.
func liveWriteHealthAcrossReopen(t *testing.T) {
	path, s, users := liveStore(t)
	var failing atomic.Bool
	faults := bolttabletest.Faults{Commit: func(context.Context) error {
		if failing.Load() {
			return errors.New("disk full")
		}
		return nil
	}}
	l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), faults))
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := l.WriteHealth()
	failing.Store(true)
	_ = returns(t, "the Update", func() error { return l.Update(t.Context(), putRow(users, 1, 1)) })
	failing.Store(false)
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if l.WriteHealth() != h {
		t.Error("WriteHealth() answered another value after the reopen")
	}
	if r := h.Record(); !r.Failing || r.Failures != 1 {
		t.Errorf("after the reopen %+v, want the earlier failure kept", r)
	}
	if err := returns(t, "the Update", func() error { return l.Update(t.Context(), putRow(users, 2, 2)) }); err != nil {
		t.Fatal(err)
	}
	if r := h.Record(); r.Failing || r.Failures != 1 || r.LastOK.IsZero() {
		t.Errorf("after the new open's commit %+v, want it healthy with the failure counted", r)
	}
}

func TestWriteHealthAfterFence(t *testing.T) {
	path, s, users := liveStore(t)
	var f metaFault
	l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), f.faults()))
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	h := l.WriteHealth()
	f.armed.Store(true)
	_ = l.Update(t.Context(), putRow(users, 1, 1))
	f.armed.Store(false)
	if r := h.Record(); !r.Failing || !r.Fenced {
		t.Errorf("after the fence %+v, want Failing and Fenced", r)
	}
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if r := h.Record(); !r.Failing || r.Fenced {
		t.Errorf("after the reopen %+v, want Failing kept and Fenced false", r)
	}
	if err := l.Update(t.Context(), putRow(users, 2, 2)); err != nil {
		t.Fatal(err)
	}
	if !h.Healthy() {
		t.Errorf("after the new open's first commit %+v, want healthy", h.Record())
	}
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if r := h.Record(); r.Fenced {
		t.Errorf("after Close %+v, want Fenced false with no open", r)
	}
	t.Run("a fenced open closed by Close", func(t *testing.T) {
		path, s, users := liveStore(t)
		var f metaFault
		l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), f.faults()))
		if err := l.Open(t.Context()); err != nil {
			t.Fatal(err)
		}
		f.armed.Store(true)
		_ = l.Update(t.Context(), putRow(users, 1, 1))
		f.armed.Store(false)
		if err := l.Close(closeContext(t)); !errors.Is(err, bolttable.ErrWriteFenced) {
			t.Errorf("Close of the fenced open = %v, want its fence", err)
		}
		if r := l.WriteHealth().Record(); r.Fenced || !r.Failing {
			t.Errorf("after Close %+v, want Fenced false with no open and Failing kept", r)
		}
	})
}

// liveErrIsTheOpensFence is TestFenceIdentity's Live.Err arm: a fenced
// Live's Err is its open's *WriteFenceError itself.
func liveErrIsTheOpensFence(t *testing.T) {
	path, s, users := liveStore(t)
	var f metaFault
	l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), f.faults()))
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	_ = returns(t, "the Update", func() error { return l.Update(t.Context(), putRow(users, 1, 1)) })
	f.armed.Store(false)
	db, release, err := l.Pin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if l.Err() != db.Err() {
		t.Errorf("Live.Err() = %v, want the open's *WriteFenceError %v itself", l.Err(), db.Err())
	}
}

// fencedCloseFailureLive is TestFencedCloseFailure's Live.Reopen arm: a
// fenced open whose engine close fails stops the Reopen with Err the
// join, the descriptor closed once, and a following Reopen serves.
func fencedCloseFailureLive(t *testing.T) {
	path, s, users := liveStore(t)
	var f metaFault
	var asked atomic.Int64
	faults := f.faults()
	faults.Close = func() error {
		if asked.Add(1) == 1 {
			return errors.New("engine close")
		}
		return nil
	}
	l := newLive(t, path, s, bolttabletest.WithFaults(storeOptions(), faults))
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	_ = returns(t, "the Update", func() error { return l.Update(t.Context(), putRow(users, 1, 1)) })
	f.armed.Store(false)
	err := l.Reopen(closeContext(t))
	if !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
		t.Fatalf("Reopen = %v, want the fence joined with ErrCloseFailed", err)
	}
	if e := l.Err(); !errors.Is(e, bolttable.ErrWriteFenced) || !errors.Is(e, bolttable.ErrCloseFailed) {
		t.Errorf("Err() = %v, want the join", e)
	}
	if n := asked.Load(); n != 1 || descriptorsOn(t, path) != 0 {
		t.Errorf("Faults.Close asked %d times with %d descriptors left, want once and none", n, descriptorsOn(t, path))
	}
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatalf("the following Reopen = %v", err)
	}
	if err := returns(t, "the Update", func() error { return l.Update(t.Context(), putRow(users, 2, 2)) }); err != nil {
		t.Errorf("a write after the reopen = %v, want an unfenced open", err)
	}
}

// editReport changes every element of every slice r holds, nested ones
// included.
func editReport(r bolttable.Report) {
	for _, entries := range [][]bolttable.JournalEntry{r.PendingResets, r.Upgrade.Cleared} {
		for i := range entries {
			entries[i].Table = "edited"
			for j := range entries[i].Findings {
				entries[i].Findings[j].Declaration = "edited"
			}
		}
	}
	for i := range r.Reach {
		r.Reach[i].Grant = "edited"
	}
	for i := range r.Upgrade.Damaged {
		r.Upgrade.Damaged[i].Table = "edited"
		for j := range r.Upgrade.Damaged[i].Keys {
			r.Upgrade.Damaged[i].Keys[j] = "edited"
		}
	}
}

func reportJSON(t *testing.T, r *bolttable.Report) string {
	t.Helper()
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestOnOpenHooksEachGetTheirOwnReport(t *testing.T) {
	for _, c := range []struct {
		name    string
		fixture func(t *testing.T) (string, *bolttable.Schema)
		holds   func(r bolttable.Report) bool
	}{
		{"an open that clears a table others can reach", func(t *testing.T) (string, *bolttable.Schema) {
			cl := clearable()
			path := createContract(t, cl)
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
			openPending(t, path, revised(cl, "app.t", "b"))
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
			chmodPath(t, path, 0o644)
			return path, revised(cl, "app.t", "c").schema(t)
		}, func(r bolttable.Report) bool {
			return len(r.PendingResets) == 2 && len(r.PendingResets[0].Findings) > 0 && len(r.Upgrade.Cleared) == 1 && len(r.Reach) > 0
		}},
		{"an open whose decode pass finds a damaged row", func(t *testing.T) (string, *bolttable.Schema) {
			base := storedPair()
			path := createContract(t, valued(base, jsonValue[metaHold]()))
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"meta":{"x":1}}`, 2: `{"meta":`})
			return path, valued(base, jsonValue[metaX]()).schema(t)
		}, func(r bolttable.Report) bool {
			return len(r.Upgrade.Damaged) == 1 && len(r.Upgrade.Damaged[0].Keys) == 1
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path, s := c.fixture(t)
			l := newLive(t, path, s, bolttable.Options{Name: "app"})
			var first, second string
			mustOnOpen(t, l, func(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
				if !c.holds(r) {
					return fmt.Errorf("the fixture's report is %+v; the case needs its slices filled", r)
				}
				first = reportJSON(t, &r)
				editReport(r)
				return nil
			})
			mustOnOpen(t, l, func(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
				second = reportJSON(t, &r)
				return nil
			})
			if err := l.Open(t.Context()); err != nil {
				t.Fatal(err)
			}
			later, err := l.Report(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if second != first {
				t.Errorf("the second hook read %s, want %s, untouched by the first hook's edits", second, first)
			}
			if got := reportJSON(t, &later); got != first {
				t.Errorf("Live.Report after the hooks = %s, want %s, untouched by the first hook's edits", got, first)
			}
		})
	}
}
