package bolttable_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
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
	closeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.Close(closeCtx); err != nil {
		return err
	}
	holdUntilStdinCloses()
	return nil
}

func TestCommitFailureBeforeMetaDoesNotFence(t *testing.T) {
	path := newStore(t)
	cmd := exec.Command(os.Args[0])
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
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "y") }); err != nil {
			t.Errorf("the next Update = %v, want nil", err)
		}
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
