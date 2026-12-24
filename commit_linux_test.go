package bolttable_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"os/signal"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	bolterrors "go.etcd.io/bbolt/errors"
)

func init() {
	childActions["commit-past-fsize"] = commitPastFileSizeLimit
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

// commitPastFileSizeLimit runs in a child process: with RLIMIT_FSIZE at
// the data file's size, a commit that grows the file must fail as known and
// without a fence, and once the limit is lifted the next must commit. DB.Err
// answers the failure until then, past a run that wrote nothing.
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
	size, lift, err := limitToSize(path)
	if err != nil {
		return err
	}
	grow := func(tx *bolttable.Tx) error { return bolttable.TxPut(tx, []byte("big"), make([]byte, size+1<<20)) }
	err = db.Update(ctx, grow)
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) {
		return fmt.Errorf("a commit past RLIMIT_FSIZE = %w, want ErrCommit and not ErrCommitUnknown", err)
	}
	if err := errors.Join(lift(), db.Update(ctx, noWrite)); err != nil {
		return err
	}
	if err := db.Err(); !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrWriteFenced) {
		return fmt.Errorf("DB.Err after the failure = %w, want ErrCommit and no fence", err)
	}
	if err := db.Update(ctx, grow); err != nil {
		return fmt.Errorf("the commit once the file may grow = %w, want nil", err)
	}
	return errors.Join(db.Err(), db.Close(ctx))
}

func TestCommitFailureBeforeMetaDoesNotFence(t *testing.T) {
	path := newStore(t)
	runChildToEnd(t, "commit-past-fsize", path)
	if !stored(t, openStore(t, path), "big") {
		t.Error("the commit after the limit was lifted is not in the file")
	}
}

// limitToSize limits the process's file size to path's size, which it
// answers, with SIGXFSZ ignored; lift takes the limit away again.
func limitToSize(path string) (size int64, lift func() error, err error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, nil, err
	}
	signal.Ignore(syscall.SIGXFSZ)
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		return 0, nil, err
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: uint64(fi.Size()), Max: limit.Max}); err != nil {
		return 0, nil, err
	}
	return fi.Size(), func() error { return syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit) }, nil
}

// TestErrIsTheLastSavesFailure: DB.Err is nil until a save fails, whatever
// else a call answered, and nil again once one succeeded.
func TestErrIsTheLastSavesFailure(t *testing.T) {
	failing := true
	faults := bolttabletest.Faults{Commit: func(ctx context.Context) error {
		if ctx.Value(commitKey{}) != nil && failing {
			return errors.New("commit fault")
		}
		return nil
	}}
	db, users := callbackStore(t, bolttabletest.WithFaults(storeOptions(), faults))
	done, cancel := context.WithCancel(t.Context())
	cancel()
	for name, call := range map[string]func() error{
		"fn's own error": func() error { return db.Update(t.Context(), func(*bolttable.Tx) error { return errors.New("app") }) },
		"a nil fn":       func() error { return db.Update(t.Context(), nil) },
		"a done context": func() error { return db.Update(done, putRow(users, 6, 1)) },
		"a poisoned run": func() error {
			return db.Update(t.Context(), func(tx *bolttable.Tx) error { return users.Put(tx, 7, nil) })
		},
	} {
		if err := call(); err == nil || db.Err() != nil {
			t.Errorf("%s = %v and then DB.Err = %v, want an error and nil", name, err, db.Err())
		}
	}
	bad := context.WithValue(t.Context(), commitKey{}, true)
	if err := db.Update(bad, putRow(users, 1, 1)); !errors.Is(err, bolttable.ErrCommit) || db.Err() != err { //nolint:errorlint // the save's own answer
		t.Errorf("a failed save = %v and DB.Err = %v, want ErrCommit as both", err, db.Err())
	}
	failing = false
	if err := db.Update(bad, putRow(users, 1, 1)); err != nil || db.Err() != nil {
		t.Errorf("the next save = %v and DB.Err = %v, want nil as both", err, db.Err())
	}
}

// TestLostMappingFences rests on two bbolt v1.5.1 facts a change of the pin
// re-checks: beginTx answers ErrInvalidMapping when db.data is nil (db.go),
// and a remap happens only before tx.write (tx.go), so a failed remap leaves
// the meta check's read unable to begin.
func TestLostMappingFences(t *testing.T) {
	db, users, path := callbackStoreAt(t, storeOptions())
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
	wantUnknown(t, "the commit", db.Update(t.Context(), putRow(users, 1, 1)))
	restore()
	if err := db.View(t.Context(), viewNothing); err != db.Err() || errors.Is(err, bolttable.ErrInvalidFile) { //nolint:errorlint // the open's one fence
		t.Errorf("View = %v, want the fence %v and never ErrInvalidFile", err, db.Err())
	}
	lost = false
	wantFencedClose(t, db)
	closeDB(t, openStore(t, path))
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
		})
	}
}

func TestEnginePanicInCommitIsClassified(t *testing.T) {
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
	})
	t.Run("cursor panic in a View", func(t *testing.T) {
		db, users, path := callbackStoreAt(t, storeOptions())
		breakRootPage(t, path)
		err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, _, err := users.Get(r, 1)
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
	b := fileBytes(t, path)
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
