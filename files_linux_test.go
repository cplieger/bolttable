package bolttable_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	bolterrors "go.etcd.io/bbolt/errors"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	childActions["lock"] = func(path string) error {
		l, err := bolttable.TryLockPath(path)
		if err != nil {
			return err
		}
		holdUntilStdinCloses()
		return l.Release()
	}
	childActions["create"] = func(path string) error {
		if err := os.WriteFile(path, []byte(foreign), 0o600); err != nil {
			return err
		}
		holdUntilStdinCloses()
		return nil
	}
}

// foreign is what a child process writes at a name bolttable publishes.
const foreign = "a file another actor created"

// engineSentinels is every sentinel of go.etcd.io/bbolt/errors.
var engineSentinels = []error{
	bolterrors.ErrDatabaseNotOpen, bolterrors.ErrInvalid, bolterrors.ErrInvalidMapping,
	bolterrors.ErrVersionMismatch, bolterrors.ErrChecksum, bolterrors.ErrTimeout,
	bolterrors.ErrTxNotWritable, bolterrors.ErrTxClosed, bolterrors.ErrDatabaseReadOnly,
	bolterrors.ErrFreePagesNotLoaded, bolterrors.ErrBucketNotFound, bolterrors.ErrBucketExists,
	bolterrors.ErrBucketNameRequired, bolterrors.ErrKeyRequired, bolterrors.ErrKeyTooLarge,
	bolterrors.ErrValueTooLarge, bolterrors.ErrMaxSizeReached, bolterrors.ErrIncompatibleValue,
	bolterrors.ErrSameBuckets, bolterrors.ErrDifferentDB,
}

func tryLock(t *testing.T, path string) *bolttable.Lock {
	t.Helper()
	l, err := bolttable.TryLockPath(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Release(); err != nil {
			t.Error(err)
		}
	})
	return l
}

// fileErr requires err to be a *FileError with check for path.
func fileErr(t *testing.T, err error, check bolttable.FileCheck, path string) *bolttable.FileError {
	t.Helper()
	var fe *bolttable.FileError
	if !errors.As(err, &fe) {
		t.Fatalf("err = %v, want a *FileError", err)
	}
	if fe.Check != check || fe.Path != path {
		t.Errorf("FileError{%q, %q}, want {%q, %q}", fe.Path, fe.Check, path, check)
	}
	if !errors.Is(err, bolttable.ErrFileRefused) {
		t.Errorf("%v does not match ErrFileRefused", err)
	}
	return fe
}

func TestLeaseExcludesEveryOpener(t *testing.T) {
	t.Run("in this process", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		l, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bolttable.TryLockPath(path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("second TryLockPath err = %v, want ErrLocked", err)
		}
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
		if err := l.Release(); err != nil {
			t.Errorf("second Release = %v, want nil", err)
		}
		tryLock(t, path)
		fi, err := os.Lstat(path + ".lock")
		if err != nil || fi.Mode() != 0o600 {
			t.Errorf("lock file %v (%v), want a kept 0600 file", fi, err)
		}
	})

	t.Run("from a child process", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		startChild(t, "lock", path)
		if _, err := bolttable.TryLockPath(path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath err = %v, want ErrLocked", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := bolttable.LockPath(ctx, path)
		if !errors.Is(err, bolttable.ErrLocked) || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("LockPath err = %v, want ErrLocked joined with context.DeadlineExceeded", err)
		}
		if waited := time.Since(start); waited < 150*time.Millisecond {
			t.Errorf("LockPath answered after %v, before its context ended", waited)
		}
	})

	t.Run("LockPath takes a free lease", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		l, err := bolttable.LockPath(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bolttable.TryLockPath(path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath beside LockPath err = %v, want ErrLocked", err)
		}
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestLeaseErrorsTranslated(t *testing.T) {
	for _, c := range []struct {
		name  string
		plant func(t *testing.T, lock string)
	}{
		{"symlink", func(t *testing.T, lock string) {
			target := filepath.Join(filepath.Dir(lock), "target")
			if err := os.WriteFile(target, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, lock); err != nil {
				t.Fatal(err)
			}
		}},
		{"directory", func(t *testing.T, lock string) {
			if err := os.Mkdir(lock, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{"mode 0644", func(t *testing.T, lock string) {
			if err := os.WriteFile(lock, nil, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(lock, 0o644); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		for _, e := range []struct {
			name string
			lock func(string) (*bolttable.Lock, error)
		}{
			{"TryLockPath", bolttable.TryLockPath},
			{"LockPath", func(p string) (*bolttable.Lock, error) { return bolttable.LockPath(t.Context(), p) }},
		} {
			t.Run(c.name+" "+e.name, func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "x.db")
				c.plant(t, path+".lock")
				before := snapshot(t, dir)
				l, err := e.lock(path)
				releaseIfHeld(t, l)
				fileErr(t, err, bolttable.FileLock, path+".lock")
				for _, s := range engineSentinels {
					if errors.Is(err, s) {
						t.Errorf("%v matches the engine's %v", err, s)
					}
				}
				for _, s := range sentinels {
					if s.err != bolttable.ErrFileRefused && errors.Is(err, s.err) {
						t.Errorf("%v matches %s", err, s.name)
					}
				}
				sameTree(t, dir, before)
			})
		}
	}
}

// misuseTouchingNothing requires LockPath and TryLockPath of path to answer
// ErrMisuse and leave dir as it was.
func misuseTouchingNothing(t *testing.T, dir, path string) {
	t.Helper()
	before := snapshot(t, dir)
	l, err := bolttable.TryLockPath(path)
	releaseIfHeld(t, l)
	if !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("TryLockPath(%q) err = %v, want ErrMisuse", path, err)
	}
	l, err = bolttable.LockPath(t.Context(), path)
	releaseIfHeld(t, l)
	if !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("LockPath(%q) err = %v, want ErrMisuse", path, err)
	}
	sameTree(t, dir, before)
}

func TestReservedNamesFoldCase(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, ".X.DB.BOLTTABLE"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		filepath.Join(dir, ".X.DB.BOLTTABLE", "y"),
		filepath.Join(dir, ".x.db.bolttable", "y"),
		filepath.Join(dir, ".x.db.bolttable"),
		filepath.Join(dir, "x.db.LOC\u212A"),
		filepath.Join(dir, "x.db.lock"),
		filepath.Join(dir, "x.db.Lock"),
	} {
		t.Run(filepath.Base(path), func(t *testing.T) { misuseTouchingNothing(t, dir, path) })
	}
	t.Run("a name that only looks reserved", func(t *testing.T) {
		for _, name := range []string{".bolttable", "x.bolttable", "x.locks", "lock"} {
			tryLock(t, filepath.Join(dir, name))
		}
	})
}

func TestPathRules(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{"", dir + "/", filepath.Join(dir, "x.db") + "/", dir + "/.", dir + "/..", filepath.Join(dir, "x.db.lock")} {
		t.Run("refuses "+path, func(t *testing.T) { misuseTouchingNothing(t, dir, path) })
	}

	t.Run("a relative path is made absolute at the call", func(t *testing.T) {
		here, elsewhere := t.TempDir(), t.TempDir()
		t.Chdir(here)
		l, err := bolttable.TryLockPath("rel.db")
		if err != nil {
			t.Fatal(err)
		}
		t.Chdir(elsewhere)
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(filepath.Join(here, "rel.db.lock")); err != nil {
			t.Errorf("no lock file in the directory of the call: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(elsewhere, "rel.db.lock")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("a lock file appeared in the later working directory: %v", err)
		}
	})

	t.Run("a missing parent", func(t *testing.T) {
		path := filepath.Join(dir, "missing", "x.db")
		for _, lock := range []func() (*bolttable.Lock, error){
			func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path) },
			func() (*bolttable.Lock, error) { return bolttable.LockPath(t.Context(), path) },
		} {
			l, err := lock()
			releaseIfHeld(t, l)
			fileErr(t, err, bolttable.FileLock, path+".lock")
			if !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("err = %v, want fs.ErrNotExist", err)
			}
		}
		if _, err := os.Lstat(filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the parent was created: %v", err)
		}
	})
}

func TestStoreInsidePrivateDirRefused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.db")
	tryLock(t, path)
	pd := openPrivateDir(t, dir, "x.db")
	if err := pd.Copies.WriteFile("old-1", []byte("copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	private := filepath.Join(dir, bolttable.PrivateDirName("x.db"))
	for _, p := range []string{filepath.Join(private, "copies", "old-1"), filepath.Join(private, "work", "y")} {
		t.Run(filepath.Base(p), func(t *testing.T) { misuseTouchingNothing(t, dir, p) })
	}
}

func TestDataFileOwnerOnly(t *testing.T) {
	for _, c := range []struct {
		name  string
		plant func(t *testing.T, path string)
		want  error
	}{
		{"mode 0644", func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte("rows"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, 0o644); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"fifo", func(t *testing.T, path string) {
			if err := syscall.Mkfifo(path, 0o600); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"symlink", func(t *testing.T, path string) {
			target := filepath.Join(t.TempDir(), "target")
			if err := os.WriteFile(target, []byte("rows"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"directory", func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"missing", func(*testing.T, string) {}, fs.ErrNotExist},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "x.db")
			c.plant(t, path)
			before := snapshot(t, dir)
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				var f *os.File
				f, err = bolttable.OpenDataFile(openAnchor(t, dir), "x.db")
				if f != nil {
					t.Error("a refused data file was opened")
					_ = f.Close()
				}
			}()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the open did not return within 5 s")
			}
			fileErr(t, err, bolttable.FileData, path)
			if c.want != nil && !errors.Is(err, c.want) {
				t.Errorf("err = %v, want %v", err, c.want)
			}
			sameTree(t, dir, before)
		})
	}

	t.Run("an owner-only regular file opens", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "x.db"), []byte("rows"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := bolttable.OpenDataFile(openAnchor(t, dir), "x.db")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
