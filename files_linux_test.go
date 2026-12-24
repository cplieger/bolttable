package bolttable_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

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

// fileErr requires err to be a *FileError with check naming path, a path
// relative to the data file's directory, "" for the data file and that
// directory.
func fileErr(t *testing.T, err error, check, path string) {
	t.Helper()
	var fe *bolttable.FileError
	if !errors.As(err, &fe) {
		t.Fatalf("err = %v, want a *FileError", err)
	}
	if fe.Check != check || !filepath.IsAbs(fe.Path) || !strings.HasSuffix(fe.Path, path) {
		t.Errorf("FileError{%q, %q}, want {an absolute path ending in %q, %q}", fe.Path, fe.Check, path, check)
	}
	if !errors.Is(err, bolttable.ErrFileRefused) {
		t.Errorf("%v does not match ErrFileRefused", err)
	}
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
		noErr(t, l.Release())
		if err := l.Release(); err != nil {
			t.Errorf("second Release = %v, want nil", err)
		}
		holdLock(t, path)
		fi, err := os.Lstat(path + ".lock")
		if err != nil || fi.Mode() != 0o600 {
			t.Errorf("lock file %v (%v), want a kept 0600 file", fi, err)
		}
	})

	t.Run("from a child process", func(t *testing.T) {
		path := newStore(t)
		startChild(t, "lock", path)
		if err := openSteps[0].open(t, path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("Open beside a child's lease = %v, want ErrLocked", err)
		}
		if _, err := bolttable.TryLockPath(path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath err = %v, want ErrLocked", err)
		}
		// The child holds the lease outside the bubble, whose clock moves
		// only while LockPath waits between its tries.
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := bolttable.LockPath(ctx, path)
			if !errors.Is(err, bolttable.ErrLocked) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 200*time.Millisecond {
				t.Errorf("LockPath err = %v after %v of the bubble's clock, want ErrLocked joined with context.DeadlineExceeded at its deadline", err, time.Since(start))
			}
		})
	})

	t.Run("every writable opener", func(t *testing.T) {
		path := newStore(t)
		l, err := bolttable.TryLockPath(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range openSteps[:2] {
			if err := e.open(t, path); !errors.Is(err, bolttable.ErrLocked) {
				t.Errorf("%s beside a Lock = %v, want ErrLocked", e.name, err)
			}
		}
		noErr(t, l.Release())
		openStore(t, path)
		if _, err := bolttable.TryLockPath(path); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath beside an open DB = %v, want ErrLocked", err)
		}
	})

	t.Run("an adopted Lock", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path)
		o := storeOptions()
		o.Lock = l
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		if second, err := bolttable.Open(t.Context(), path, storeSchema(t), o); !errors.Is(err, bolttable.ErrLocked) {
			closeIfOpen(t, second)
			t.Errorf("a second Open under the Lock = %v, want ErrLocked", err)
		}
		closeDB(t, db)
		if err := l.Release(); err != nil {
			t.Fatalf("Release after the DB closed = %v", err)
		}
		other := holdLock(t, filepath.Join(filepath.Dir(path), "y.db"))
		for _, c := range []struct {
			name string
			lock *bolttable.Lock
		}{{"a Lock of another path", other}, {"a released Lock", l}} {
			o.Lock = c.lock
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
			closeIfOpen(t, db)
			if !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("%s = %v, want ErrMisuse", c.name, err)
			}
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
		noErr(t, l.Release())
	})
}

func TestLeaseRefusesWhatIsNoFile(t *testing.T) {
	for _, c := range []struct {
		name  string
		plant func(t *testing.T, lock string)
	}{
		{"symlink", func(t *testing.T, lock string) {
			target := filepath.Join(filepath.Dir(lock), "target")
			noErr(t, os.WriteFile(target, nil, 0o600))
			noErr(t, os.Symlink(target, lock))
		}},
		{"directory", func(t *testing.T, lock string) {
			noErr(t, os.Mkdir(lock, 0o700))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "x.db")
			c.plant(t, path+".lock")
			before := snapshot(t, dir)
			l, err := bolttable.TryLockPath(path)
			releaseIfHeld(t, l)
			fileErr(t, err, bolttable.FileLock, "x.db.lock")
			sameTree(t, dir, before)
		})
	}
}

func TestLeaseTakesAWideLockFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	lock := path + ".lock"
	noErr(t, errors.Join(os.WriteFile(lock, []byte(foreign), 0o600), os.Chmod(lock, 0o644)))
	planted, err := os.Stat(lock)
	if err != nil {
		t.Fatal(err)
	}
	before := snapshot(t, filepath.Dir(path))
	l := holdLock(t, path)
	beside, err := bolttable.TryLockPath(path)
	releaseIfHeld(t, beside)
	if !errors.Is(err, bolttable.ErrLocked) {
		t.Errorf("TryLockPath beside the lease err = %v, want ErrLocked", err)
	}
	noErr(t, l.Release())
	if leased, err := os.Stat(lock); err != nil || !os.SameFile(planted, leased) {
		t.Errorf("the lease replaced the lock file (%v)", err)
	}
	sameTree(t, filepath.Dir(path), before)
}

// misuseTouchingNothing requires every call that writes at path, and with
// look a Look as well, to answer ErrMisuse and leave dir as it was.
func misuseTouchingNothing(t *testing.T, dir, path string, look bool) {
	t.Helper()
	before := snapshot(t, dir)
	l, err := bolttable.TryLockPath(path)
	releaseIfHeld(t, l)
	calls := map[string]error{"TryLockPath": err, "Open": openSteps[0].open(t, path)}
	l, calls["LockPath"] = bolttable.LockPath(t.Context(), path)
	releaseIfHeld(t, l)
	if look {
		_, calls["Look"] = bolttable.Look(t.Context(), path)
	}
	for call, err := range calls {
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("%s(%q) err = %v, want ErrMisuse", call, path, err)
		}
	}
	sameTree(t, dir, before)
}

func TestReservedNamesFoldCase(t *testing.T) {
	dir := t.TempDir()
	noErr(t, os.Mkdir(filepath.Join(dir, ".X.DB.BOLTTABLE"), 0o700))
	for _, path := range []string{
		filepath.Join(dir, ".X.DB.BOLTTABLE", "y"),
		filepath.Join(dir, ".x.db.bolttable", "y"),
		filepath.Join(dir, ".x.db.bolttable"),
		filepath.Join(dir, "x.db.LOC\u212A"),
		filepath.Join(dir, "x.db.lock"),
		filepath.Join(dir, "x.db.Lock"),
	} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			misuseTouchingNothing(t, dir, path, strings.HasPrefix(filepath.Base(path), "x.db."))
		})
	}
	t.Run("a name that only looks reserved", func(t *testing.T) {
		for _, name := range []string{".bolttable", "x.bolttable", "x.locks", "lock"} {
			holdLock(t, filepath.Join(dir, name))
		}
	})
}

func TestPathRules(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{"", dir + "/", filepath.Join(dir, "x.db") + "/", dir + "/.", dir + "/..", filepath.Join(dir, "x.db.lock")} {
		t.Run("refuses "+path, func(t *testing.T) {
			misuseTouchingNothing(t, dir, path, true)
		})
	}

	t.Run("a missing parent", func(t *testing.T) {
		path := filepath.Join(dir, "missing", "x.db")
		l, err := bolttable.TryLockPath(path)
		releaseIfHeld(t, l)
		fileErr(t, err, bolttable.FileLock, "x.db.lock")
		for _, e := range openSteps {
			err := e.open(t, path)
			check, at := bolttable.FileLock, "x.db.lock"
			if e.name == "Look" {
				check, at = bolttable.FileData, ""
			}
			fileErr(t, err, check, at)
			if !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("%s err = %v, want fs.ErrNotExist", e.name, err)
			}
		}
		if _, err := os.Lstat(filepath.Join(dir, "missing")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the parent was created: %v", err)
		}
	})

	t.Run("a relative path opens the file of the call's directory", func(t *testing.T) {
		here, elsewhere := t.TempDir(), t.TempDir()
		t.Chdir(here)
		db, err := createStore(t.Context(), "rel.db", storeSchema(t), storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Chdir(elsewhere)
		closeDB(t, db)
		if _, err := os.Lstat(filepath.Join(here, "rel.db")); err != nil {
			t.Errorf("no data file in the directory of the call: %v", err)
		}
		if entries, _ := os.ReadDir(elsewhere); len(entries) != 0 {
			t.Errorf("the later working directory holds %v", entries)
		}
	})
}

func TestStoreInsidePrivateDirRefused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.db")
	holdLock(t, path)
	pd := openPrivateDir(t, dir, "x.db")
	noErr(t, pd.Copies.WriteFile("old-1", []byte("copy"), 0o600))
	private := filepath.Join(dir, bolttable.PrivateDirName("x.db"))
	for _, p := range []string{filepath.Join(private, "copies", "old-1"), filepath.Join(private, "work", "y")} {
		t.Run(filepath.Base(p), func(t *testing.T) { misuseTouchingNothing(t, dir, p, false) })
	}
	t.Run("a Look reads a copy", func(t *testing.T) {
		src := newStore(t)
		b := fileBytes(t, src)
		noErr(t, pd.Copies.WriteFile("old-2", b, 0o600))
		if _, err := bolttable.Look(t.Context(), filepath.Join(private, "copies", "old-2")); err != nil {
			t.Error(err)
		}
	})
}

// TestDataPathMustBeAFile: no call follows, opens or changes what is no
// regular file, and none waits for a pipe's other end.
func TestDataPathMustBeAFile(t *testing.T) {
	for name, plant := range map[string]func(path string) error{
		"fifo":      func(path string) error { return syscall.Mkfifo(path, 0o600) },
		"directory": func(path string) error { return os.Mkdir(path, 0o700) },
		"symlink":   func(path string) error { return os.Symlink(newStore(t), path) },
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.db")
			noErr(t, plant(path))
			before := mode(t, path)
			for _, e := range openSteps {
				if !e.exists {
					continue
				}
				done := make(chan error, 1)
				go func() { done <- e.open(t, path) }()
				fileErr(t, await(t, done, e.name+"'s answer"), bolttable.FileData, "x.db")
				if after := mode(t, path); after != before {
					t.Errorf("%s changed the data path: %v, was %v", e.name, after, before)
				}
			}
		})
	}
}
