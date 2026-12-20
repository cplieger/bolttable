package bolttable_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"os/signal"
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
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	childActions["commit-past-fsize"] = commitPastFileSizeLimit
	noEngineErrorCases = append(noEngineErrorCases, noEngineErrorCase{"commit failure", func(t *testing.T) error {
		db := openStore(t, newStore(t))
		t.Cleanup(bolttable.SetCommitHook(func(func() error) error { return bolterrors.ErrDatabaseNotOpen }))
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
		if !errors.Is(err, bolttable.ErrCommit) {
			t.Errorf("a failed commit = %v, want ErrCommit", err)
		}
		return err
	}})
	outageClassCases = append(outageClassCases,
		outageClassCase{"Update's own error", func(t *testing.T) error {
			db := openStore(t, newStore(t))
			return db.Update(t.Context(), func(*bolttable.Tx) error { return errors.New("app") })
		}, ""},
		outageClassCase{"memory fault in a commit's engine call", faultedCommit, unwritable},
	)
	writeOutcomeCases = append(writeOutcomeCases, writeOutcomeCase{
		name: "memory fault in a commit's engine call", err: faultedCommit, want: writeFault,
		check: func(t *testing.T, err error) {
			if !errors.Is(err, bolttable.ErrReadFault) || errors.Is(err, bolttable.ErrInvalidFile) || errors.Is(err, bolttable.ErrCommitUnknown) {
				t.Errorf("%v: want ErrReadFault under ErrCommit, not ErrInvalidFile or ErrCommitUnknown", err)
			}
		},
	})
}

// faultSink keeps memoryFault's load from being optimized away.
var faultSink byte

// memoryFault reads a page mapped with no access, which faults; under
// debug.SetPanicOnFault the fault is a panic carrying the address.
func memoryFault() {
	b, err := syscall.Mmap(-1, 0, os.Getpagesize(), syscall.PROT_NONE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		panic(err)
	}
	defer func() { _ = syscall.Munmap(b) }()
	faultSink = b[0]
}

// faultedCommit answers an Update whose engine Commit call faults before
// it reaches the engine.
func faultedCommit(t *testing.T) error {
	db := openStore(t, newStore(t))
	t.Cleanup(bolttable.SetCommitHook(func(func() error) error {
		memoryFault()
		return nil
	}))
	return db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
}

// commitPastFileSizeLimit runs in a child process: with RLIMIT_FSIZE at
// the data file's size and SIGXFSZ ignored, a commit that grows the file
// must fail as known, naming no path, and once the limit is lifted the
// next must commit.
func commitPastFileSizeLimit(path string) error {
	ctx := context.Background()
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	db, err := bolttable.Open(ctx, path, s, storeOptions())
	if err != nil {
		return err
	}
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	signal.Ignore(syscall.SIGXFSZ)
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		return err
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: uint64(fi.Size()), Max: limit.Max}); err != nil {
		return err
	}
	grow := func(tx *bolttable.Tx) error {
		return bolttable.TxPut(tx, []byte("big"), make([]byte, fi.Size()+1<<20))
	}
	err = db.Update(ctx, grow)
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) {
		return fmt.Errorf("a commit past RLIMIT_FSIZE = %v, want ErrCommit and not ErrCommitUnknown", err)
	}
	if strings.Contains(err.Error(), filepath.Dir(path)) {
		return fmt.Errorf("a commit past RLIMIT_FSIZE = %q, which names the store's directory", err)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		return err
	}
	if err := db.Update(ctx, grow); err != nil {
		return fmt.Errorf("the commit once the file may grow = %v, want nil", err)
	}
	closeCtx, cancel := context.WithTimeout(ctx, watchdog)
	defer cancel()
	if err := db.Close(closeCtx); err != nil {
		return err
	}
	holdUntilStdinCloses()
	return nil
}

func TestCommitFailureBeforeMetaDoesNotFence(t *testing.T) {
	path := newStore(t)
	cmd := exec.CommandContext(watchContext(t), os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"=commit-past-fsize", childEnv+"_PATH="+path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(stdout).ReadString('\n')
	_ = stdin.Close()
	if err := cmd.Wait(); err != nil || line != "ready\n" {
		t.Fatalf("child: %v, %q: %s", err, line, stderr.String())
	}
	db := openStore(t, path)
	var size int
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, _ := bolttable.TxGet(r, []byte("big"))
		size = len(v)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if size == 0 {
		t.Error("the commit after the limit was lifted is not in the file")
	}
}

func TestMetaCheckClassifies(t *testing.T) {
	const top = math.MaxInt
	for _, c := range []struct {
		name   string
		served int
		known  bool
	}{
		{"predecessor", top - 1, true},
		{"attempted", top, false},
		{"earlier", top - 2, false},
		{"the engine's -1", -1, false},
		{"zero", 0, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := bolttable.CommitKnown(c.served, top); got != c.known {
				t.Errorf("served %d after attempting %d: known %v, want %v", c.served, top, got, c.known)
			}
		})
	}
	for _, beginErr := range []error{bolterrors.ErrInvalidMapping, errors.New("other")} {
		t.Run("a read that cannot begin: "+beginErr.Error(), func(t *testing.T) {
			db := openStore(t, newStore(t))
			armed := false
			t.Cleanup(bolttable.SetBeginHook(func() error {
				if armed {
					return beginErr
				}
				return nil
			}))
			t.Cleanup(bolttable.SetCommitHook(func(func() error) error {
				armed = true
				return errors.New("write failed")
			}))
			err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
			if !errors.Is(err, bolttable.ErrCommitUnknown) || errors.Is(err, bolttable.ErrCommit) {
				t.Errorf("the commit = %v, want ErrCommitUnknown and not ErrCommit", err)
			}
			if class, ok := bolttable.OutageClass(err); !ok || class != unwritable {
				t.Errorf("OutageClass = %v, %v; want unwritable", class, ok)
			}
		})
	}
	t.Run("a lost mapping", testLostMapping)
}

// testLostMapping is TestMetaCheckClassifies' lost-mapping arm. It rests
// on two bbolt v1.5.1 facts a change of the pin re-checks: beginTx
// answers ErrInvalidMapping when db.data is nil (db.go), and a remap
// happens only before tx.write (tx.go), so a failed remap leaves the meta
// check's read unable to begin.
func testLostMapping(t *testing.T) {
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	db, users, path := callbackStoreAt(t, o)
	lost := false
	t.Cleanup(bolttable.SetBeginHook(func() error {
		if lost {
			return bolterrors.ErrInvalidMapping
		}
		return nil
	}))
	restore := bolttable.SetCommitHook(func(func() error) error {
		lost = true
		return errors.New("remap failed")
	})
	t.Cleanup(restore)
	err := db.Update(t.Context(), putRow(users, 1, 1))
	restore()
	wantUnknown(t, "the commit", err)
	fe := fenceOf(t, db)
	if got := seen.all(); len(got) != 1 || got[0].Reserved == nil || got[0].Reserved.Kind != bolttable.ReservedGap {
		t.Errorf("OnCommit received %+v, want the gap change", got)
	}
	verr := db.View(t.Context(), func(*bolttable.ReadTx) error { return nil })
	if got, ok := errors.AsType[*bolttable.WriteFenceError](verr); !ok || got != fe || errors.Is(verr, bolttable.ErrInvalidFile) {
		t.Errorf("View = %v, want the open's *WriteFenceError and never ErrInvalidFile", verr)
	}
	if class, ok := bolttable.OutageClass(verr); !ok || class != unwritable {
		t.Errorf("OutageClass(View) = %v, %v; want unwritable", class, ok)
	}
	lost = false
	cerr := db.Close(closeContext(t))
	if got, ok := cerr.(*bolttable.WriteFenceError); !ok || got != fe { //nolint:errorlint // the fence alone is the answer
		t.Errorf("Close = %v, want the *WriteFenceError alone", cerr)
	}
	reopened, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	if err != nil {
		t.Fatalf("Open after the close = %v, want the lease released", err)
	}
	closeDB(t, reopened)
}

func TestEnginePanicInCommitIsClassified(t *testing.T) {
	t.Run("before the engine's Commit", func(t *testing.T) {
		db := openStore(t, newStore(t))
		restore := bolttable.SetCommitHook(func(func() error) error { panic("engine") })
		t.Cleanup(restore)
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
		restore()
		pe, ok := errors.AsType[*bolttable.PanicError](err)
		if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) || !ok || pe.Value != "engine" {
			t.Errorf("Update = %v, want ErrCommit with the *PanicError and not ErrCommitUnknown", err)
		}
		if stored(t, db, "x") {
			t.Error("the failed commit stored its key")
		}
		wantFenced(t, "the next Update", db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "y") }))
	})
	t.Run("after the engine's Commit", func(t *testing.T) {
		db := openStore(t, newStore(t))
		restore := bolttable.SetCommitHook(func(commit func() error) error {
			if err := commit(); err != nil {
				return err
			}
			panic("engine")
		})
		t.Cleanup(restore)
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
		restore()
		if !errors.Is(err, bolttable.ErrCommitUnknown) || errors.Is(err, bolttable.ErrCommit) {
			t.Errorf("Update = %v, want ErrCommitUnknown and not ErrCommit", err)
		}
	})
	t.Run("memory fault before the engine's Commit", func(t *testing.T) {
		err := faultedCommit(t)
		if !errors.Is(err, bolttable.ErrCommit) || !errors.Is(err, bolttable.ErrReadFault) || errors.Is(err, bolttable.ErrCommitUnknown) {
			t.Errorf("Update = %v, want ErrCommit and ErrReadFault and not ErrCommitUnknown", err)
		}
		if class, ok := bolttable.OutageClass(err); !ok || class != unwritable {
			t.Errorf("OutageClass = %v, %v; want unwritable", class, ok)
		}
	})
	t.Run("memory fault after the engine's Commit", func(t *testing.T) {
		db := openStore(t, newStore(t))
		restore := bolttable.SetCommitHook(func(commit func() error) error {
			if err := commit(); err != nil {
				return err
			}
			memoryFault()
			return nil
		})
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") })
		restore()
		if !errors.Is(err, bolttable.ErrCommitUnknown) || !errors.Is(err, bolttable.ErrReadFault) || errors.Is(err, bolttable.ErrCommit) {
			t.Errorf("Update = %v, want ErrCommitUnknown and ErrReadFault and not ErrCommit", err)
		}
		if class, ok := bolttable.OutageClass(err); !ok || class != unwritable {
			t.Errorf("OutageClass = %v, %v; want unwritable", class, ok)
		}
		if got := bolttable.WriteOutcome(err); got != writeFault {
			t.Errorf("WriteOutcome = %v, want OutcomeWriteFault", got)
		}
	})
	t.Run("cursor panic in a View", func(t *testing.T) {
		path := newStore(t)
		db := openStore(t, path)
		breakRootPage(t, path)
		err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, err := r.Declarations()
			return err
		})
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("a read over a page of no valid type = %v, want ErrInvalidFile", err)
		}
	})
}

// breakRootPage clears the page-type flags of the root page the newer
// meta names, which the engine's cursor panics on.
func breakRootPage(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pageSize := int(binary.LittleEndian.Uint32(b[16+8:]))
	meta := func(i int) (txid, root uint64) {
		m := b[i*pageSize+16:]
		return binary.LittleEndian.Uint64(m[48:]), binary.LittleEndian.Uint64(m[16:])
	}
	tx0, root := meta(0)
	if tx1, root1 := meta(1); tx1 > tx0 {
		root = root1
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.WriteAt([]byte{0, 0}, int64(root)*int64(pageSize)+8); err != nil {
		t.Fatal(err)
	}
}

type exitArm struct {
	armed, failing atomic.Bool // failing: the test's write failed and its meta check comes next
	fired          atomic.Int32
}

func (x *exitArm) exit() {
	x.fired.Add(1)
	runtime.Goexit()
}

// TestCommitStepExitKeepsItsOutcome ends the committing goroutine at each
// call of the commit step that can end it once the engine's Commit ran.
// Each fn runs once; a commit the engine made delivers once and never runs
// again; an unknown one answers ErrCommitUnknown, fences the open and
// delivers its gap; an interrupted one answers ErrCommit and fences.
func TestCommitStepExitKeepsItsOutcome(t *testing.T) {
	errFailed := errors.New("the commit failed")
	const (
		committed = iota
		unknown
		interrupted
	)
	for _, c := range []struct {
		name    string
		outcome int
		exits   int32  // the exit calls the arm makes; 0 for one
		line    string // the log line that ends the goroutine
		faults  func(x *exitArm) bolttabletest.Faults
		hooks   func(t *testing.T, x *exitArm)
	}{
		{name: "the drift.flagged line", line: "bolttable.drift.flagged"},
		{name: "Faults.AfterMeta", faults: func(x *exitArm) bolttabletest.Faults {
			return bolttabletest.Faults{AfterMeta: func(cm bolttabletest.Commit) bool {
				if !cm.Library && x.armed.CompareAndSwap(true, false) {
					x.exit()
				}
				return false
			}}
		}},
		{name: "the commit hook after the engine's commit", hooks: func(t *testing.T, x *exitArm) {
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				err := commit()
				if err == nil && x.armed.CompareAndSwap(true, false) {
					x.exit()
				}
				return err
			}))
		}},
		{name: "the commit hook before the engine's commit", outcome: unknown, hooks: func(t *testing.T, x *exitArm) {
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if x.armed.CompareAndSwap(true, false) {
					x.exit()
				}
				return commit()
			}))
		}},
		{name: "the commit hook before the engine's commit, then the clean-up's rollback", outcome: unknown, exits: 2, hooks: func(t *testing.T, x *exitArm) {
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if x.armed.CompareAndSwap(true, false) {
					x.failing.Store(true)
					x.exit()
				}
				return commit()
			}))
			t.Cleanup(bolttable.SetRollbackHook(func(rollback func() error) error {
				if x.failing.CompareAndSwap(true, false) {
					x.exit()
				}
				return rollback()
			}))
		}},
		{name: "the meta check after a commit the hook failed", outcome: unknown, hooks: func(t *testing.T, x *exitArm) {
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				err := commit()
				if err == nil && x.armed.CompareAndSwap(true, false) {
					x.failing.Store(true)
					return errFailed
				}
				return err
			}))
			t.Cleanup(bolttable.SetBeginHook(func() error {
				if x.failing.CompareAndSwap(true, false) {
					x.exit()
				}
				return nil
			}))
		}},
		{name: "latch step 2", outcome: unknown, faults: unknownAfterMeta, hooks: exitAtLatch(2)},
		{name: "latch step 3", outcome: unknown, faults: unknownAfterMeta, hooks: exitAtLatch(3)},
		{name: "latch step 3 of an interrupted commit", outcome: interrupted, hooks: func(t *testing.T, x *exitArm) {
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if x.armed.CompareAndSwap(true, false) {
					panic("engine commit")
				}
				return commit()
			}))
			exitAtLatch(3)(t, x)
		}},
		{name: "the dropped fence cause line", outcome: unknown, line: "bolttable.fence.cause_dropped", hooks: func(t *testing.T, x *exitArm) {
			// The failed commit's rollback panics, fencing the open first,
			// and its meta check cannot read the file: an unknown commit
			// whose own latch drops its cause.
			failCommit(t, x, errFailed)
			t.Cleanup(bolttable.SetRollbackHook(func(rollback func() error) error {
				_ = rollback()
				if x.failing.Load() {
					panic("engine rollback")
				}
				return nil
			}))
			t.Cleanup(bolttable.SetBeginHook(func() error {
				if x.failing.CompareAndSwap(true, false) {
					return errors.New("the meta read failed")
				}
				return nil
			}))
		}},
		{name: "the meta check after a failed commit", outcome: unknown, hooks: func(t *testing.T, x *exitArm) {
			failCommit(t, x, errFailed)
			t.Cleanup(bolttable.SetBeginHook(func() error {
				if x.failing.CompareAndSwap(true, false) {
					x.exit()
				}
				return nil
			}))
		}},
		{name: "the meta check after a failed commit, then latch step 2 of its clean-up", outcome: unknown, exits: 2, hooks: func(t *testing.T, x *exitArm) {
			failCommit(t, x, errFailed)
			t.Cleanup(bolttable.SetBeginHook(func() error {
				if x.failing.CompareAndSwap(true, false) {
					x.exit()
				}
				return nil
			}))
			exitAtLatch(2)(t, x)
		}},
		{name: "the rollback after a failed commit", outcome: unknown, hooks: func(t *testing.T, x *exitArm) {
			failCommit(t, x, errFailed)
			t.Cleanup(bolttable.SetRollbackHook(func(rollback func() error) error {
				if x.failing.CompareAndSwap(true, false) {
					x.exit()
				}
				return rollback()
			}))
		}},
	} {
		for _, mode := range []string{"Update", "Batch"} {
			t.Run(c.name+", "+mode, func(t *testing.T) {
				t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
				x := &exitArm{}
				log := &goexitLog{recorder: &recorder{}, name: c.line}
				var seen changes
				o := storeOptions()
				o.Logger, o.OnCommit = slog.New(log), seen.onCommit
				if c.faults != nil {
					o = bolttabletest.WithFaults(o, c.faults(x))
				}
				f := fixtureWith(t, o)
				// Row 9's DeleteDamaged flags the counters, so its commit logs
				// drift.flagged.
				plantRow(t, f.db, f.users, u64(9), []byte("{not json"))
				if c.hooks != nil {
					c.hooks(t, x)
				}
				var runs [3]atomic.Int32
				var after atomic.Int32
				write := func(k uint64) func(*bolttable.Tx) error {
					return func(tx *bolttable.Tx) error {
						runs[min(k, 2)].Add(1)
						if k == 1 && c.line == "bolttable.drift.flagged" {
							if _, err := f.users.DeleteDamaged(tx, 9); err != nil {
								return err
							}
						}
						if err := f.users.Put(tx, k, &user{Name: "x"}); err != nil {
							return err
						}
						return tx.AfterCommit(func(context.Context) { after.Add(1) })
					}
				}
				members := 1
				before := f.db.WriteHealth().Record()
				last, delivered := slices.Max(append(seen.revs(), 0)), len(seen.all())
				x.armed.Store(true)
				if mode == "Update" {
					exitsUnanswered(t, "the Update", func() { _ = f.db.Update(t.Context(), write(1)) })
				} else {
					members = 2
					for i, ch := range joinInOrder(t, f.db, nil, write(1), write(2)) {
						what := fmt.Sprintf("member %d", i+1)
						switch err := await(t, ch, "a member"); {
						case c.outcome == unknown:
							wantUnknown(t, what, err)
						case c.outcome == interrupted:
							wantInterrupted(t, what, err, nil)
						case err != nil:
							t.Errorf("%s = %v, want nil", what, err)
						}
					}
				}
				if n, want := x.fired.Load()+log.exits.Load(), max(c.exits, 1); n != want {
					t.Fatalf("the exit points ended %d goroutines, want %d", n, want)
				}
				for k := 1; k <= members; k++ {
					if n := runs[k].Load(); n != 1 {
						t.Errorf("member %d's fn ran %d times, want once: a commit the engine made ran again", k, n)
					}
				}
				r := f.db.WriteHealth().Record()
				switch {
				case c.outcome == committed && (!r.LastOK.After(before.LastOK) || r.Failing):
					t.Errorf("the write health after the exit = %+v, want the commit recorded as succeeded", r)
				case c.outcome == unknown && (!r.Failing || !errors.Is(r.LastErr, bolttable.ErrCommitUnknown) || r.Failures != before.Failures+1):
					t.Errorf("the write health after the exit = %+v, want one failure recorded, of an unknown commit", r)
				case c.outcome == interrupted && (!r.Failing || !errors.Is(r.LastErr, bolttable.ErrCommit) || r.Failures != before.Failures+1):
					t.Errorf("the write health after the exit = %+v, want one failure recorded, of an interrupted commit", r)
				}
				next := make(chan error, 1)
				go func() { next <- f.db.Update(t.Context(), write(7)) }()
				err := await(t, next, "the next Update: the exited commit's delivery never ran")
				if c.outcome != committed {
					wantFenced(t, "the next Update", err)
					if n := after.Load(); n != 0 {
						t.Errorf("%d AfterCommit calls, want none after a failed commit", n)
					}
					after := seen.all()[delivered:]
					switch {
					case c.outcome == interrupted && len(after) != 0:
						t.Errorf("OnCommit received %+v after an interrupted commit, want nothing", after)
					case c.outcome == unknown && (len(after) != 1 || after[0].Reserved == nil || after[0].Reserved.Kind != bolttable.ReservedGap ||
						after[0].Rev != last+1 || after[0].Reserved.Through != last+uint64(members)):
						t.Errorf("OnCommit received %+v after an unknown commit, want one gap from %d through %d", after, last+1, last+uint64(members))
					}
					return
				}
				if err != nil {
					t.Fatalf("the next Update = %v", err)
				}
				if n := after.Load(); int(n) != members+1 {
					t.Errorf("%d AfterCommit calls, want %d: one per committed run", n, members+1)
				}
				for k := uint64(1); k <= uint64(members); k++ {
					if !hasRow(t, f.db, f.users, k) {
						t.Errorf("row %d is not stored", k)
					}
				}
			})
		}
	}
}

func unknownAfterMeta(x *exitArm) bolttabletest.Faults {
	return bolttabletest.Faults{AfterMeta: func(cm bolttabletest.Commit) bool {
		return !cm.Library && x.armed.CompareAndSwap(true, false)
	}}
}

func exitAtLatch(step int) func(t *testing.T, x *exitArm) {
	return func(t *testing.T, x *exitArm) {
		var once sync.Once
		t.Cleanup(bolttable.SetLatchHook(func(s int) {
			if s == step {
				once.Do(x.exit)
			}
		}))
	}
}

// failCommit fails the engine's Commit of the test's write with err,
// before it writes anything, and marks the meta check that follows.
func failCommit(t *testing.T, x *exitArm, err error) {
	t.Helper()
	t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
		if x.armed.CompareAndSwap(true, false) {
			x.failing.Store(true)
			return err
		}
		return commit()
	}))
}

func TestDetachedDeliveryHoldsClose(t *testing.T) {
	var armed atomic.Bool
	db, users := callbackStore(t, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{AfterMeta: func(cm bolttabletest.Commit) bool {
		if !cm.Library && armed.CompareAndSwap(true, false) {
			runtime.Goexit()
		}
		return false
	}}))
	// An earlier commit's AfterCommit holds the chain, so the exited
	// commit's delivery waits before it runs, held only by its hand-off.
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()
	earlier := make(chan error, 1)
	go func() {
		earlier <- db.Update(t.Context(), afterCommit(users, 1, func(context.Context) {
			close(entered)
			<-release
		}))
	}()
	await(t, entered, "the earlier commit's AfterCommit")
	var ran atomic.Bool
	armed.Store(true)
	exitsUnanswered(t, "the Update", func() {
		_ = db.Update(t.Context(), afterCommit(users, 2, func(context.Context) { ran.Store(true) }))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	drained := make(chan error, 1)
	go func() { drained <- db.Close(ctx) }()
	err := await(t, drained, "the Close with a 50 ms drain")
	if de, ok := errors.AsType[*bolttable.DrainError](err); !ok || !slices.ContainsFunc(de.Holders, func(h bolttable.Holder) bool {
		return h.Kind == bolttable.HolderDelivery && h.Label == "delivery"
	}) {
		t.Errorf("Close while the exited commit's delivery waits = %v, want a DrainError naming that delivery's holder", err)
	}
	releaseOnce()
	if err := await(t, earlier, "the earlier Update"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the exited commit's AfterCommit", ran.Load)
	closed := make(chan error, 1)
	go func() { closed <- db.Close(closeContext(t)) }()
	if err := await(t, closed, "Close"); err != nil {
		t.Errorf("Close = %v, want nil once the deliveries finished", err)
	}
}
