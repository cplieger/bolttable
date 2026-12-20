package bolttable_test

import (
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

func TestRewriteLayoutStoresServedPlusOffset(t *testing.T) {
	held := func(t *testing.T, path string) *bolttable.Lock {
		t.Helper()
		return boundedLock(t, path)
	}
	release := func(t *testing.T, lock *bolttable.Lock) {
		t.Helper()
		if err := returns(t, "the Lock's release", lock.Release); err != nil {
			t.Fatal(err)
		}
	}
	// layout is RewriteLayout under lock, bounded.
	layout := func(t *testing.T, lock any, offset int) error {
		t.Helper()
		return returns(t, "RewriteLayout", func() error { return seam.RewriteLayout(lock, offset) })
	}
	rewrite := func(t *testing.T, path string, offset int) error {
		t.Helper()
		lock, err := returns2(t, "TryLockPath", func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, nil) })
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := returns(t, "the Lock's release", lock.Release); err != nil {
				t.Error(err)
			}
		}()
		return layout(t, lock, offset)
	}
	createdWith := func(t *testing.T, s *bolttable.Schema) string {
		t.Helper()
		path := tenantStore(t)
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), path, s, storeOptions(), nil) })
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		return path
	}
	created := func(t *testing.T) string { t.Helper(); return createdWith(t, storeSchema(t)) }
	open := func(t *testing.T, path string) error {
		t.Helper()
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		})
		if err == nil {
			closeDB(t, db)
		}
		return err
	}
	wantStored := func(t *testing.T, err error, offset int) {
		t.Helper()
		le, ok := errors.AsType[*bolttable.LayoutError](err)
		if !ok || int(le.Stored) != int(bolttable.ServedLayout)+offset || le.Served != bolttable.ServedLayout {
			t.Errorf("open = %v, want a *LayoutError storing %d", err, int(bolttable.ServedLayout)+offset)
		}
	}
	pathFree := func(t *testing.T, err error) {
		t.Helper()
		eachInTree(err, func(e error) { assertRendersNoTenant(t, e) })
	}
	engineOpens := func(t *testing.T) *int {
		t.Helper()
		n := 0
		t.Cleanup(bolttable.SetEngineOpen(func(p string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
			n++
			return bbolt.Open(p, mode, o)
		}))
		return &n
	}
	read := func(t *testing.T, path string) []byte {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	synced := func(t *testing.T, path string) {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// published writes b as a new file at path and makes its name durable,
	// as RewriteLayout's caller must.
	published := func(t *testing.T, path string, b []byte) {
		t.Helper()
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		synced(t, path)
		synced(t, filepath.Dir(path))
	}
	markRel := func(path string) string {
		return filepath.Join(bolttable.PrivateDirName(filepath.Base(path)), "install.mark")
	}
	t.Run("a layout above the build's, then the served one", func(t *testing.T) {
		path := created(t)
		if err := rewrite(t, path, 1); err != nil {
			t.Fatal(err)
		}
		wantStored(t, open(t, path), 1)
		if err := rewrite(t, path, 0); err != nil {
			t.Fatal(err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after offset 0 = %v, want nil", err)
		}
	})
	t.Run("a layout below the build's", func(t *testing.T) {
		path := created(t)
		if err := rewrite(t, path, -1); err != nil {
			t.Fatal(err)
		}
		if err := open(t, path); !errors.Is(err, bolttable.ErrFormat) {
			t.Errorf("open = %v, want ErrFormat", err)
		}
		err := func() error { defer bolttable.SetServedLayout(bolttable.ServedLayout - 1)(); return open(t, path) }()
		if err != nil {
			t.Errorf("open by a build serving layout %d = %v, want nil", bolttable.ServedLayout-1, err)
		}
	})
	t.Run("a store with no table, rewritten twice", func(t *testing.T) {
		s, err := bolttable.NewSchema("app")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}); err != nil {
			t.Fatal(err)
		}
		path := createdWith(t, s)
		for _, offset := range []int{1, 2} {
			if err := rewrite(t, path, offset); err != nil {
				t.Fatal(err)
			}
			_, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, s, storeOptions()) })
			wantStored(t, err, offset)
		}
	})
	t.Run("a store held open", func(t *testing.T) {
		path := created(t)
		lock := held(t, path)
		o := storeOptions()
		o.Lock = lock
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, storeSchema(t), o) })
		if err != nil {
			t.Fatal(err)
		}
		err = layout(t, lock, 1)
		if rerr := returns(t, "the Lock's release", lock.Release); !errors.Is(rerr, bolttable.ErrMisuse) {
			t.Errorf("Release beside the open DB after the refused rewrite = %v, want ErrMisuse", rerr)
		}
		closeDB(t, db)
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("RewriteLayout = %v, want ErrLocked", err)
		}
		if err := layout(t, lock, 1); err != nil {
			t.Errorf("RewriteLayout after the DB closed = %v, want nil", err)
		}
	})
	t.Run("a lease no longer held", func(t *testing.T) {
		path := created(t)
		lock, err := returns2(t, "TryLockPath", func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, nil) })
		if err != nil {
			t.Fatal(err)
		}
		if err := returns(t, "the Lock's release", lock.Release); err != nil {
			t.Fatal(err)
		}
		for _, l := range []any{lock, path, (*bolttable.Lock)(nil), &bolttable.Lock{}} {
			if err := layout(t, l, 1); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("RewriteLayout(%T) = %v, want ErrMisuse", l, err)
			}
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrites = %v, want nil", err)
		}
	})
	t.Run("a store open read-only, the meta write failing", func(t *testing.T) {
		path := created(t)
		db, err := returns2(t, "OpenReadOnly", func() (*bolttable.ReadDB, error) {
			return bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		})
		if err != nil {
			t.Fatal(err)
		}
		reader := descriptorsOn(t, path)
		writes := 0
		err = func() error {
			defer bolttable.SetMetaWriteHook(func(int64, []byte) error { writes++; return syscall.EIO })()
			return rewrite(t, path, 1)
		}()
		if n := descriptorsOn(t, path); n != reader {
			t.Errorf("%d descriptors on the file after the refused rewrite, want the reader's %d", n, reader)
		}
		if cerr := returns(t, "the store's Close", func() error { return db.Close(closeContext(t)) }); cerr != nil {
			t.Fatal(cerr)
		}
		if !errors.Is(err, bolttable.ErrLocked) || writes != 0 {
			t.Errorf("RewriteLayout = %v after %d meta writes beside a read-only open, want ErrLocked before any", err, writes)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrite = %v, want nil", err)
		}
	})
	t.Run("a durable-meta step that fails", func(t *testing.T) {
		for name, arm := range map[string]func(func() error) (restore func()){
			"the meta write": func(fail func() error) func() {
				return bolttable.SetMetaWriteHook(func(int64, []byte) error { return fail() })
			},
			"the data sync": bolttable.SetDataSyncHook,
		} {
			t.Run(name, func(t *testing.T) {
				path := created(t)
				before := read(t, path)
				lock := held(t, path)
				engines := engineOpens(t)
				err := func() error { defer arm(func() error { return syscall.EIO })(); return layout(t, lock, 1) }()
				wantMetaRefusal(t, err, syscall.EIO)
				wantBytes(t, path, before)
				if *engines != 0 || descriptorsOn(t, path) != 0 {
					t.Errorf("the refused rewrite opened the engine %d times and left %d descriptors, want 0 and 0", *engines, descriptorsOn(t, path))
				}
				if err := layout(t, lock, 1); err != nil {
					t.Fatalf("RewriteLayout again under the same lease = %v, want nil", err)
				}
				release(t, lock)
				wantStored(t, open(t, path), 1)
			})
		}
	})
	t.Run("a data path that is a link", func(t *testing.T) {
		target := created(t)
		path := filepath.Join(t.TempDir(), "link.db")
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
		fe, ok := errors.AsType[*bolttable.FileError](rewrite(t, path, 1))
		if !ok || fe.Check != bolttable.FileData {
			t.Errorf("RewriteLayout = %v, want a *FileError for the data file", fe)
		}
		if err := open(t, target); err != nil {
			t.Errorf("open of the link's target = %v, want nil", err)
		}
	})
	t.Run("a store put at the path after the lease", func(t *testing.T) {
		dir := t.TempDir()
		parent := filepath.Join(dir, "a")
		if err := os.Mkdir(parent, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(parent, "app.db")
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		lock := held(t, path)
		moved := filepath.Join(dir, "b")
		if err := os.Rename(parent, moved); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(parent, 0o700); err != nil {
			t.Fatal(err)
		}
		other, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, other)
		// Only the store put at the path has a mark, so a lookup by name
		// would refuse the rewrite.
		if err := underLock(t, path, func(l *bolttable.Lock) error { return l.MarkInstall([]byte("other")) }); err != nil {
			t.Fatal(err)
		}
		if err := layout(t, lock, 1); err != nil {
			t.Fatal(err)
		}
		release(t, lock)
		if err := underLock(t, path, func(l *bolttable.Lock) error { return l.ClearInstall() }); err != nil {
			t.Fatal(err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open of the store put at the path = %v, want nil", err)
		}
		wantStored(t, open(t, filepath.Join(moved, "app.db")), 1)
	})
	t.Run("a standing install mark", func(t *testing.T) {
		path := created(t)
		before := read(t, path)
		lock := held(t, path)
		if err := lock.MarkInstall([]byte("install")); err != nil {
			t.Fatal(err)
		}
		err := layout(t, lock, 1)
		if n := descriptorsOn(t, privateOf(path)); n != 0 {
			t.Errorf("%d descriptors left on the private directory, want 0", n)
		}
		if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FileInstall || fe.Path() != markRel(path) {
			t.Errorf("RewriteLayout = %v, want a *FileError for the install mark at %s", err, markRel(path))
		}
		if err != nil && strings.Contains(err.Error(), markRel(path)) {
			t.Errorf("RewriteLayout's text %q names the mark's path", err)
		}
		pathFree(t, err)
		wantBytes(t, path, before)
		if rec, ok, err := lock.InstallMark(); err != nil || !ok || string(rec) != "install" {
			t.Errorf("InstallMark after the refused rewrite = %q, %v, %v, want the mark kept", rec, ok, err)
		}
		if err := lock.ClearInstall(); err != nil {
			t.Fatal(err)
		}
		if err := layout(t, lock, 1); err != nil {
			t.Errorf("RewriteLayout after the mark cleared = %v, want nil", err)
		}
	})
	t.Run("a copied store file", func(t *testing.T) {
		for name, private := range map[string]bool{"with no private directory": false, "beside an empty private directory": true} {
			t.Run(name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "copy.db")
				published(t, path, read(t, created(t)))
				if private {
					if err := os.Mkdir(privateOf(path), 0o700); err != nil {
						t.Fatal(err)
					}
					synced(t, filepath.Dir(path))
				}
				syncs := 0
				err := func() error {
					defer bolttable.SetSyncDir(func(string) error { syncs++; return nil })()
					return rewrite(t, path, 1)
				}()
				if n := descriptorsOn(t, privateOf(path)); n != 0 {
					t.Errorf("%d descriptors left on the private directory, want 0", n)
				}
				if err != nil {
					t.Fatal(err)
				}
				if syncs != 0 {
					t.Errorf("the rewrite synced %d directories, want 0", syncs)
				}
				entries, err := os.ReadDir(privateOf(path))
				switch {
				case !private && !errors.Is(err, fs.ErrNotExist):
					t.Errorf("the rewrite made a private directory (%v), want none", err)
				case private && (err != nil || len(entries) != 0):
					t.Errorf("the private directory holds %v (%v) after the rewrite, want it empty", entries, err)
				}
				wantStored(t, open(t, path), 1)
			})
		}
	})
	t.Run("a private directory gone after its check", func(t *testing.T) {
		path := created(t)
		before := read(t, path)
		lock := held(t, path)
		t.Cleanup(bolttable.SetDirOpenHook(func(rel string) {
			if rel == bolttable.PrivateDirName(filepath.Base(path)) {
				if err := os.RemoveAll(privateOf(path)); err != nil {
					t.Error(err)
				}
			}
		}))
		err := layout(t, lock, 1)
		if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FilePrivateDir {
			t.Errorf("RewriteLayout = %v, want a *FileError for the private directory", err)
		}
		pathFree(t, err)
		wantBytes(t, path, before)
	})
	t.Run("a file the page check refuses", func(t *testing.T) {
		truncated := created(t)
		if err := os.Truncate(truncated, 8192); err != nil {
			t.Fatal(err)
		}
		empty := filepath.Join(t.TempDir(), "empty.db")
		if err := os.WriteFile(empty, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		engines := engineOpens(t)
		for _, path := range []string{truncated, empty} {
			before := read(t, path)
			if err := rewrite(t, path, 1); !errors.Is(err, bolttable.ErrInvalidFile) {
				t.Errorf("RewriteLayout(%s) = %v, want ErrInvalidFile", filepath.Base(path), err)
			}
			wantBytes(t, path, before)
			if n := descriptorsOn(t, path); n != 0 {
				t.Errorf("%d descriptors left on %s, want 0", n, filepath.Base(path))
			}
		}
		if *engines != 0 {
			t.Errorf("the refused rewrites opened the engine %d times, want 0", *engines)
		}
	})
	t.Run("a missing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent.db")
		if err := rewrite(t, path, 1); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("RewriteLayout = %v, want fs.ErrNotExist", err)
		}
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("RewriteLayout left a data file (%v)", err)
		}
	})
	t.Run("an engine open failing on a short name", func(t *testing.T) {
		// The file's one-letter name, e, occurs in EIO's own words, so a
		// projection that cut the name out of the text would break them.
		path := filepath.Join(filepath.Dir(tenantStore(t)), "e")
		db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
			return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		})
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		lock := held(t, path)
		closes := 0
		err = func() error {
			defer bolttable.SetCloseDescriptor(func(*os.File) { closes++ })()
			defer bolttable.SetEngineOpen(func(p string, _ os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
				f, err := o.OpenFile(p, os.O_RDWR, 0)
				if err != nil {
					t.Errorf("the engine could not take the checked descriptor: %v", err)
				} else if err := f.Close(); err != nil {
					t.Errorf("close of the checked descriptor = %v", err)
				}
				return nil, &fs.PathError{Op: "open", Path: p, Err: syscall.EIO}
			})()
			return layout(t, lock, 1)
		}()
		if !errors.Is(err, syscall.EIO) || !strings.Contains(fmt.Sprint(err), syscall.EIO.Error()) {
			t.Errorf("RewriteLayout = %v, want EIO in its own words", err)
		}
		pathFree(t, err)
		if closes != 0 {
			t.Errorf("the library closed %d descriptors it had handed to the engine, want 0", closes)
		}
		if err := layout(t, lock, 1); err != nil {
			t.Errorf("RewriteLayout again under the same lease = %v, want nil", err)
		}
	})
	t.Run("an engine close failing", func(t *testing.T) {
		path := created(t)
		lock := held(t, path)
		err := func() error {
			defer bolttable.SetEngineClose(func(err error) error {
				if err != nil {
					return err
				}
				return &fs.PathError{Op: "close", Path: path, Err: syscall.EIO}
			})()
			return layout(t, lock, 1)
		}()
		if !errors.Is(err, bolttable.ErrCloseFailed) || !errors.Is(err, syscall.EIO) {
			t.Errorf("RewriteLayout = %v, want ErrCloseFailed with EIO", err)
		}
		pathFree(t, err)
		release(t, lock)
		wantStored(t, open(t, path), 1)
	})
	t.Run("a commit hook that answers nil without the engine's commit", func(t *testing.T) {
		path := created(t)
		lock := held(t, path)
		err := func() error {
			defer bolttable.SetCommitHook(func(func() error) error { return nil })()
			return layout(t, lock, 1)
		}()
		if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) {
			t.Errorf("RewriteLayout = %v, want ErrCommit: the engine never committed the layout record", err)
		}
		release(t, lock)
		if err := open(t, path); err != nil {
			t.Errorf("open after the failed rewrite = %v, want nil: the layout record is unchanged", err)
		}
	})
	t.Run("a commit hook that panics after the engine's commit", func(t *testing.T) {
		path := created(t)
		lock := held(t, path)
		err := func() error {
			defer bolttable.SetCommitHook(func(commit func() error) error {
				if err := commit(); err != nil {
					return err
				}
				panic("engine")
			})()
			return layout(t, lock, 1)
		}()
		if !errors.Is(err, bolttable.ErrCommitUnknown) || errors.Is(err, bolttable.ErrCommit) {
			t.Errorf("RewriteLayout = %v, want ErrCommitUnknown: the engine committed the layout record", err)
		}
		release(t, lock)
		wantStored(t, open(t, path), 1)
	})
	t.Run("a layout outside a uint32", func(t *testing.T) {
		path := created(t)
		if err := rewrite(t, path, -int(bolttable.ServedLayout)-1); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("RewriteLayout = %v, want ErrMisuse", err)
		}
		err := func() error { defer bolttable.SetServedLayout(math.MaxUint32)(); return rewrite(t, path, 1) }()
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("RewriteLayout past the top layout = %v, want ErrMisuse", err)
		}
		if err := open(t, path); err != nil {
			t.Errorf("open after the refused rewrite = %v, want nil", err)
		}
	})
	for _, end := range []struct {
		served, layout uint32
		offset         int
	}{
		{bolttable.ServedLayout, 0, -int(bolttable.ServedLayout)},
		{math.MaxUint32 - 1, math.MaxUint32, 1},
	} {
		t.Run(fmt.Sprintf("a rewrite to layout %d", end.layout), func(t *testing.T) {
			path := created(t)
			if err := func() error { defer bolttable.SetServedLayout(end.served)(); return rewrite(t, path, end.offset) }(); err != nil {
				t.Fatalf("RewriteLayout = %v, want nil", err)
			}
			if err := func() error { defer bolttable.SetServedLayout(end.layout)(); return open(t, path) }(); err != nil {
				t.Errorf("open by a build serving layout %d = %v, want nil", end.layout, err)
			}
		})
	}
}

func TestRewriteLayoutRollbackGoexitReleasesTheFile(t *testing.T) {
	path := newStore(t)
	lock := boundedLock(t, path)
	restoreCommit := bolttable.SetCommitHook(func(func() error) error { return syscall.EIO })
	restoreRollback := bolttable.SetRollbackGoexitFirst()
	restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
	t.Cleanup(restore)
	exitsUnanswered(t, "the layout rewrite", func() { _ = seam.RewriteLayout(lock, 0) })
	restore()
	if err := returns(t, "the Lock's release", lock.Release); err != nil {
		t.Fatal(err)
	}
	closeDB(t, openStore(t, path))
}

// TestRewriteLayoutCloseExitReleasesTheFile ends the goroutine in a test's
// engine close hook, which runs after the real close: the file and the
// lease are free for the next rewrite.
func TestRewriteLayoutCloseExitReleasesTheFile(t *testing.T) {
	path := newStore(t)
	lock := boundedLock(t, path)
	restore := sync.OnceFunc(bolttable.SetEngineClose(func(error) error {
		runtime.Goexit()
		return nil
	}))
	t.Cleanup(restore)
	exitsUnanswered(t, "the layout rewrite", func() { _ = seam.RewriteLayout(lock, 0) })
	restore()
	if err := returns(t, "RewriteLayout", func() error { return seam.RewriteLayout(lock, 0) }); err != nil {
		t.Errorf("RewriteLayout again under the same lease = %v, want nil: the ended rewrite kept the file", err)
	}
}
