package bolttable_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

func init() {
	entryPointHandles["r.Space() without waiting"] = func(t *testing.T, _ []entryPointCase) {
		f := newFixture(t)
		release := holdCommit(t, f)
		returnsWithin(t, "r.Space() inside a View", func() {
			view(t, f.db, func(r *bolttable.ReadTx) {
				if _, err := r.Space(); err != nil {
					t.Errorf("r.Space() during a held commit = %v", err)
				}
			})
		})
		release()
	}
}

// holdCommit starts a write of f's row 1 whose engine commit waits until
// release is called; release then waits for the write's answer.
func holdCommit(t *testing.T, f *fixture) (release func()) {
	t.Helper()
	held, released := make(chan struct{}), make(chan struct{})
	restore := bolttable.SetCommitHook(func(commit func() error) error {
		close(held)
		<-released
		return commit()
	})
	t.Cleanup(restore)
	committed := make(chan error, 1)
	go func() {
		committed <- update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "held"}) })
	}()
	<-held
	restore()
	return func() {
		close(released)
		if err := <-committed; err != nil {
			t.Errorf("the held commit = %v, want it to complete", err)
		}
	}
}

// fillUsers puts users first to first+n-1 in one Update, each about 1 KiB.
func fillUsers(t *testing.T, f *fixture, first, n uint64) {
	t.Helper()
	name := strings.Repeat("x", 1<<10)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		for k := first; k < first+n; k++ {
			if err := f.users.Put(tx, k, &user{Name: name}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// deleteUsers deletes every second user from first to first+n-1 in tx.
func deleteUsers(tx *bolttable.Tx, f *fixture, first, n uint64) error {
	for k := first; k < first+n; k += 2 {
		if _, err := f.users.Delete(tx, k); err != nil {
			return err
		}
	}
	return nil
}

// viewSpace answers r.Space() of a View of db, with r's high-water mark.
func viewSpace(t *testing.T, db *bolttable.DB) (sp bolttable.Space, mark int64) {
	t.Helper()
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if sp, err = r.Space(); err != nil {
			t.Fatal(err)
		}
		mark = bolttable.TxMark(r)
	})
	return sp, mark
}

// viewer is a DB or a ReadDB.
type viewer interface {
	View(ctx context.Context, fn func(*bolttable.ReadTx) error) error
}

func TestSpacePageSizeIsTheFiles(t *testing.T) {
	path := newStore(t)
	size := 4 * os.Getpagesize()
	repaged := path + ".repaged"
	repage := func() error {
		src, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true})
		if err != nil {
			return err
		}
		dst, err := bbolt.Open(repaged, 0o600, &bbolt.Options{PageSize: size})
		if err != nil {
			return errors.Join(err, src.Close())
		}
		if err := errors.Join(bbolt.Compact(dst, src, 0), dst.Close(), src.Close()); err != nil {
			return err
		}
		return os.Rename(repaged, path)
	}
	if err := repage(); err != nil {
		t.Fatal(err)
	}
	pageSize := func(t *testing.T, db viewer) int {
		var sp bolttable.Space
		if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
			var err error
			sp, err = r.Space()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return sp.PageSize
	}
	t.Run("a writable open", func(t *testing.T) {
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer closeDB(t, db)
		if got := pageSize(t, db); got != size {
			t.Errorf("PageSize = %d, want the file's %d", got, size)
		}
	})
	t.Run("a read-only open", func(t *testing.T) {
		ro, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := ro.Close(closeContext(t)); err != nil {
				t.Error(err)
			}
		}()
		if got := pageSize(t, ro); got != size {
			t.Errorf("PageSize = %d, want the file's %d", got, size)
		}
	})
}

func TestSpaceReadsTheOpenFile(t *testing.T) {
	t.Run("a View's bound", func(t *testing.T) {
		f := newFixture(t)
		fillUsers(t, f, 1, 64)
		sp, mark := viewSpace(t, f.db)
		if sp.InUseBytes+sp.FreeBytes != mark {
			t.Errorf("InUseBytes %d + FreeBytes %d = %d, want the mark %d", sp.InUseBytes, sp.FreeBytes, sp.InUseBytes+sp.FreeBytes, mark)
		}
		if mark > sp.FileBytes {
			t.Errorf("the mark %d exceeds FileBytes %d", mark, sp.FileBytes)
		}
		fi, err := os.Stat(f.path)
		if err != nil {
			t.Fatal(err)
		}
		if sp.FileBytes != fi.Size() {
			t.Errorf("FileBytes = %d, want the file's size %d", sp.FileBytes, fi.Size())
		}
		if sp.PageSize != os.Getpagesize() {
			t.Errorf("PageSize = %d, want the page size the store was created with, %d", sp.PageSize, os.Getpagesize())
		}
	})
	t.Run("a write measures its snapshot", func(t *testing.T) {
		f := newFixture(t)
		var before, after bolttable.Space
		name := strings.Repeat("y", 1<<10)
		if err := update(t, f.db, func(tx *bolttable.Tx) error {
			var err error
			if before, err = tx.Space(); err != nil {
				return err
			}
			for k := uint64(1); k <= 1<<10; k++ {
				if err := f.users.Put(tx, k, &user{Name: name}); err != nil {
					return err
				}
			}
			after, err = tx.Space()
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if before != after {
			t.Errorf("tx.Space() after 1 MiB of puts = %+v, want the answer before them, %+v", after, before)
		}
		if _, mark := viewSpace(t, f.db); mark <= before.InUseBytes+before.FreeBytes {
			t.Errorf("the next View's mark %d is not above the write's %d", mark, before.InUseBytes+before.FreeBytes)
		}
	})
	t.Run("deletes free and hold pages", func(t *testing.T) {
		f := newFixture(t)
		fillUsers(t, f, 1, 1<<10)
		start, _ := viewSpace(t, f.db)
		held, done := make(chan struct{}), make(chan struct{})
		viewEnded := make(chan error, 1)
		go func() {
			viewEnded <- f.db.View(t.Context(), func(*bolttable.ReadTx) error {
				close(held)
				<-done
				return nil
			})
		}()
		<-held
		if err := update(t, f.db, func(tx *bolttable.Tx) error { return deleteUsers(tx, f, 1, 1<<10) }); err != nil {
			t.Fatal(err)
		}
		during, _ := viewSpace(t, f.db)
		if during.FreeBytes <= start.FreeBytes {
			t.Errorf("FreeBytes after deleting half the rows = %d, want above %d", during.FreeBytes, start.FreeBytes)
		}
		if during.PendingBytes <= 0 || during.PendingBytes > during.FreeBytes {
			t.Errorf("PendingBytes with a View held across the delete = %d, want in (0, FreeBytes %d]", during.PendingBytes, during.FreeBytes)
		}
		close(done)
		if err := <-viewEnded; err != nil {
			t.Fatal(err)
		}
		fillUsers(t, f, 1<<20, 1)
		if later, _ := viewSpace(t, f.db); later.PendingBytes >= during.PendingBytes {
			t.Errorf("PendingBytes after the View ended and a one-row commit = %d, want below the held %d", later.PendingBytes, during.PendingBytes)
		}
	})
	t.Run("a failed write leaves the rollback's counts", func(t *testing.T) {
		f := newFixture(t)
		fillUsers(t, f, 1, 1<<10)
		var inside bolttable.Space
		failed := errors.New("fail the write")
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			var err error
			if inside, err = tx.Space(); err != nil {
				return err
			}
			if err := deleteUsers(tx, f, 1, 1<<10); err != nil {
				return err
			}
			return failed
		})
		if !errors.Is(err, failed) {
			t.Fatalf("the failing Update = %v, want its own error", err)
		}
		next, _ := viewSpace(t, f.db)
		if next.FreeBytes != inside.FreeBytes {
			t.Errorf("FreeBytes after the rolled-back deletes = %d, want %d, the deletes not counted", next.FreeBytes, inside.FreeBytes)
		}
		if next.PendingBytes != 0 {
			t.Errorf("PendingBytes after the rollback, with no read open = %d, want 0", next.PendingBytes)
		}
		if again, _ := viewSpace(t, f.db); again != next {
			t.Errorf("a second View's Space = %+v, want the first's %+v", again, next)
		}
	})
	t.Run("a read-only open", func(t *testing.T) {
		f := newFixture(t)
		fillUsers(t, f, 1, 1<<10)
		if err := update(t, f.db, func(tx *bolttable.Tx) error { return deleteUsers(tx, f, 1, 1<<10) }); err != nil {
			t.Fatal(err)
		}
		closeDB(t, f.db)
		rdb := openFixtureReadOnly(t, f.path)
		var sp bolttable.Space
		readView(t, rdb, func(r *bolttable.ReadTx) {
			var err error
			if sp, err = r.Space(); err != nil {
				t.Fatal(err)
			}
		})
		if sp.FreeBytes <= 0 || sp.PendingBytes != 0 {
			t.Errorf("a read-only open's Space = %+v, want FreeBytes above 0 and PendingBytes 0", sp)
		}
	})
	t.Run("a rename over the path", func(t *testing.T) {
		f := newFixture(t)
		closeDB(t, f.db)
		fi, err := os.Stat(f.path)
		if err != nil {
			t.Fatal(err)
		}
		rdb := openFixtureReadOnly(t, f.path)
		other := newFixture(t)
		fillUsers(t, other, 1, 1<<10)
		closeDB(t, other.db)
		lock, err := bolttable.LockPath(t.Context(), f.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(other.path, f.path); err != nil {
			t.Fatal(err)
		}
		if err := lock.Release(); err != nil {
			t.Fatal(err)
		}
		readView(t, rdb, func(r *bolttable.ReadTx) {
			sp, err := r.Space()
			if err != nil {
				t.Fatal(err)
			}
			if sp.FileBytes != fi.Size() {
				t.Errorf("FileBytes after a rename over the path = %d, want its own file's %d", sp.FileBytes, fi.Size())
			}
		})
	})
	t.Run("no file opened per call", func(t *testing.T) {
		f := newFixture(t)
		var opens atomic.Int64
		t.Cleanup(bolttable.SetDescriptorHook(func(string, *os.File) { opens.Add(1) }))
		view(t, f.db, func(r *bolttable.ReadTx) {
			for range 8 {
				if _, err := r.Space(); err != nil {
					t.Fatal(err)
				}
			}
		})
		if n := opens.Load(); n != 0 {
			t.Errorf("Space took %d data-file descriptors, want none", n)
		}
	})
	t.Run("after its transaction", func(t *testing.T) {
		f := newFixture(t)
		var kept *bolttable.ReadTx
		view(t, f.db, func(r *bolttable.ReadTx) { kept = r })
		if _, err := kept.Space(); !errors.Is(err, bolttable.ErrTxDone) {
			t.Errorf("Space of a ReadTx kept past its View = %v, want ErrTxDone", err)
		}
		var keptTx *bolttable.Tx
		if err := update(t, f.db, func(tx *bolttable.Tx) error {
			keptTx = tx
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := keptTx.Space(); !errors.Is(err, bolttable.ErrTxDone) {
			t.Errorf("Space of a Tx kept past its Update = %v, want ErrTxDone", err)
		}
	})
}

func TestSpaceInsideWriteNeverWaits(t *testing.T) {
	t.Run("tx.Space() beside a View and a waiting writer", func(t *testing.T) {
		f := newFixture(t)
		held, done := make(chan struct{}), make(chan struct{})
		viewEnded := make(chan error, 1)
		go func() {
			viewEnded <- f.db.View(t.Context(), func(*bolttable.ReadTx) error {
				close(held)
				<-done
				return nil
			})
		}()
		<-held
		waiting := make(chan error, 1)
		var begins atomic.Int64
		if err := update(t, f.db, func(tx *bolttable.Tx) error {
			go func() { waiting <- update(t, f.db, func(*bolttable.Tx) error { return nil }) }()
			waitInFlight(t, f.db, 3) // the View, this Update and the one that waits for the writer
			restore := bolttable.SetBeginHook(func() error { begins.Add(1); return nil })
			defer restore()
			returnsWithin(t, "tx.Space() inside an Update", func() {
				if _, err := tx.Space(); err != nil {
					t.Errorf("tx.Space() = %v", err)
				}
			})
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if n := begins.Load(); n != 0 {
			t.Errorf("tx.Space() began %d engine transactions, want none", n)
		}
		close(done)
		if err := <-viewEnded; err != nil {
			t.Fatal(err)
		}
		if err := <-waiting; err != nil {
			t.Fatal(err)
		}
	})
	t.Run("r.Space() beside a committing Update", func(t *testing.T) {
		f := newFixture(t)
		release := holdCommit(t, f)
		var begins atomic.Int64
		view(t, f.db, func(r *bolttable.ReadTx) {
			restore := bolttable.SetBeginHook(func() error { begins.Add(1); return nil })
			defer restore()
			returnsWithin(t, "r.Space() inside a View", func() {
				if _, err := r.Space(); err != nil {
					t.Errorf("r.Space() = %v", err)
				}
			})
		})
		release()
		if n := begins.Load(); n != 0 {
			t.Errorf("r.Space() began %d engine transactions, want none", n)
		}
	})
}

// openFixtureReadOnly opens path, a fixture's store, read-only under the
// fixture's schema, and closes it when the test ends.
func openFixtureReadOnly(t *testing.T, path string) *bolttable.ReadDB {
	t.Helper()
	s := mustSchema(t, "app")
	declareFixture(t, &fixture{}, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	rdb, err := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rdb.Close(closeContext(t)) })
	return rdb
}

// readView runs fn in a View of rdb, failing the test on View's error.
func readView(t *testing.T, rdb *bolttable.ReadDB, fn func(r *bolttable.ReadTx)) {
	t.Helper()
	if err := rdb.View(t.Context(), func(r *bolttable.ReadTx) error {
		fn(r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// waitInFlight waits until db's registry holds n calls, failing the test
// after 5 s.
func waitInFlight(t *testing.T, db *bolttable.DB, n int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); bolttable.CallsInFlight(db) != n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("calls in flight = %d, want %d", bolttable.CallsInFlight(db), n)
		}
	}
}
