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
	"time"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	childActions["lock"] = func(path string) error {
		l, err := bolttable.TryLockPath(path, nil)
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

// tryLock holds path's lease until the test ends.
func tryLock(t *testing.T, path string) {
	t.Helper()
	l, err := returns2(t, "TryLockPath", func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, nil) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := returns(t, "the Lock's release", l.Release); err != nil {
			t.Error(err)
		}
	})
}

// fileErr requires err to be a *FileError with check naming path, a path
// relative to the data file's directory, "" for the data file and that
// directory.
func fileErr(t *testing.T, err error, check bolttable.FileCheck, path string) {
	t.Helper()
	var fe *bolttable.FileError
	if !errors.As(err, &fe) {
		t.Fatalf("err = %v, want a *FileError", err)
	}
	if fe.Check != check || fe.Path() != path {
		t.Errorf("FileError{%q, %q}, want {%q, %q}", fe.Path(), fe.Check, path, check)
	}
	if !errors.Is(err, bolttable.ErrFileRefused) {
		t.Errorf("%v does not match ErrFileRefused", err)
	}
}

func TestLeaseExcludesEveryOpener(t *testing.T) {
	t.Run("in this process", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		l, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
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
		if _, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath err = %v, want ErrLocked", err)
		}
		// The child holds the lease outside the bubble, whose clock moves
		// only while LockPath waits between its tries.
		bubble(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			_, err := bolttable.LockPath(ctx, path, nil)
			if !errors.Is(err, bolttable.ErrLocked) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 200*time.Millisecond {
				t.Errorf("LockPath err = %v after %v of the bubble's clock, want ErrLocked joined with context.DeadlineExceeded at its deadline", err, time.Since(start))
			}
		})
	})

	t.Run("every writable opener", func(t *testing.T) {
		path := newStore(t)
		l, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range openSteps[:2] {
			if err := e.open(t, path); !errors.Is(err, bolttable.ErrLocked) {
				t.Errorf("%s beside a Lock = %v, want ErrLocked", e.name, err)
			}
		}
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
		openStore(t, path)
		if _, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath beside an open DB = %v, want ErrLocked", err)
		}
	})

	t.Run("a child's lease", func(t *testing.T) {
		path := newStore(t)
		startChild(t, "lock", path)
		for _, e := range openSteps[:2] {
			if err := e.open(t, path); !errors.Is(err, bolttable.ErrLocked) {
				t.Errorf("%s beside a child's lease = %v, want ErrLocked", e.name, err)
			}
		}
	})

	t.Run("an adopted Lock", func(t *testing.T) {
		path := newStore(t)
		l, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		o := storeOptions()
		o.Lock = l
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Release(); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Release while a DB runs under the Lock = %v, want ErrMisuse", err)
		}
		if second, err := bolttable.Open(t.Context(), path, storeSchema(t), o); !errors.Is(err, bolttable.ErrLocked) {
			closeIfOpen(t, second)
			t.Errorf("a second Open under the Lock = %v, want ErrLocked", err)
		}
		closeDB(t, db)
		if _, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("TryLockPath after the DB closed = %v, want the Lock still held", err)
		}
		if err := l.Release(); err != nil {
			t.Fatalf("Release after the DB closed = %v", err)
		}
		other, err := bolttable.TryLockPath(filepath.Join(filepath.Dir(path), "y.db"), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = other.Release() }()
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

	t.Run("a read-only open holds only the engine lock", func(t *testing.T) {
		path := newStore(t)
		r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = r.Close(closeContext(t)) }()
		l, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatalf("TryLockPath beside a reader = %v", err)
		}
		defer func() { _ = l.Release() }()
		o := storeOptions()
		o.Lock = l
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrLocked) {
			t.Errorf("Open under the Lock beside a reader = %v, want ErrLocked", err)
		}
	})

	t.Run("LockPath takes a free lease", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		l, err := bolttable.LockPath(t.Context(), path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bolttable.TryLockPath(path, nil); !errors.Is(err, bolttable.ErrLocked) {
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
	} {
		for _, e := range lockForms {
			t.Run(c.name+" "+e.name, func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "x.db")
				c.plant(t, path+".lock")
				before := snapshot(t, dir)
				l, err := e.lock(t.Context(), path)
				releaseIfHeld(t, l)
				fileErr(t, err, bolttable.FileLock, "x.db.lock")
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

func TestLeaseTakesAWideLockFile(t *testing.T) {
	for _, e := range lockForms {
		t.Run(e.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "x.db")
			lock := path + ".lock"
			if err := os.WriteFile(lock, []byte(foreign), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(lock, 0o644); err != nil {
				t.Fatal(err)
			}
			planted, err := os.Stat(lock)
			if err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, dir)
			l, err := e.lock(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			beside, err := bolttable.TryLockPath(path, nil)
			releaseIfHeld(t, beside)
			if !errors.Is(err, bolttable.ErrLocked) {
				t.Errorf("TryLockPath beside the lease err = %v, want ErrLocked", err)
			}
			if err := l.Release(); err != nil {
				t.Fatal(err)
			}
			leased, err := os.Stat(lock)
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(planted, leased) {
				t.Error("the lease replaced the lock file")
			}
			sameTree(t, dir, before)
		})
	}
}

var lockForms = []struct {
	name string
	lock func(context.Context, string) (*bolttable.Lock, error)
}{
	{"TryLockPath", func(_ context.Context, p string) (*bolttable.Lock, error) { return bolttable.TryLockPath(p, nil) }},
	{"LockPath", func(ctx context.Context, p string) (*bolttable.Lock, error) { return bolttable.LockPath(ctx, p, nil) }},
}

// misuseTouchingNothing requires LockPath and TryLockPath of path to answer
// ErrMisuse and leave dir as it was.
func misuseTouchingNothing(t *testing.T, dir, path string) {
	t.Helper()
	before := snapshot(t, dir)
	l, err := returns2(t, "TryLockPath", func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, nil) })
	releaseIfHeld(t, l)
	if !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("TryLockPath(%q) err = %v, want ErrMisuse", path, err)
	}
	l, err = returns2(t, "LockPath", func() (*bolttable.Lock, error) { return bolttable.LockPath(t.Context(), path, nil) })
	releaseIfHeld(t, l)
	if !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("LockPath(%q) err = %v, want ErrMisuse", path, err)
	}
	for _, e := range openSteps[:2] {
		if err := e.open(t, path); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("%s(%q) err = %v, want ErrMisuse", e.name, path, err)
		}
	}
	sameTree(t, dir, before)
}

// readOnlyMisuse requires OpenReadOnly of path to answer ErrMisuse and leave
// dir as it was.
func readOnlyMisuse(t *testing.T, dir, path string) {
	t.Helper()
	before := snapshot(t, dir)
	if err := openSteps[2].open(t, path); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("OpenReadOnly(%q) err = %v, want ErrMisuse", path, err)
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
		t.Run(filepath.Base(path), func(t *testing.T) {
			misuseTouchingNothing(t, dir, path)
			if strings.HasPrefix(filepath.Base(path), "x.db.") {
				readOnlyMisuse(t, dir, path)
			}
		})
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
		t.Run("refuses "+path, func(t *testing.T) {
			misuseTouchingNothing(t, dir, path)
			readOnlyMisuse(t, dir, path)
		})
	}

	t.Run("a relative path is made absolute at the call", func(t *testing.T) {
		here, elsewhere := t.TempDir(), t.TempDir()
		t.Chdir(here)
		l, err := bolttable.TryLockPath("rel.db", nil)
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
			func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, nil) },
			func() (*bolttable.Lock, error) { return bolttable.LockPath(t.Context(), path, nil) },
		} {
			l, err := lock()
			releaseIfHeld(t, l)
			fileErr(t, err, bolttable.FileLock, "x.db.lock")
			if !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("err = %v, want fs.ErrNotExist", err)
			}
		}
		for _, e := range openSteps {
			err := e.open(t, path)
			check, at := bolttable.FileLock, "x.db.lock"
			if e.name == "OpenReadOnly" {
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
		db, err := bolttable.Create(t.Context(), "rel.db", storeSchema(t), storeOptions(), nil)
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
	tryLock(t, path)
	pd := openPrivateDir(t, dir, "x.db")
	if err := pd.Copies.WriteFile("old-1", []byte("copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	private := filepath.Join(dir, bolttable.PrivateDirName("x.db"))
	for _, p := range []string{filepath.Join(private, "copies", "old-1"), filepath.Join(private, "work", "y")} {
		t.Run(filepath.Base(p), func(t *testing.T) { misuseTouchingNothing(t, dir, p) })
	}
	t.Run("OpenReadOnly reads a copy", func(t *testing.T) {
		src := newStore(t)
		b, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := pd.Copies.WriteFile("old-2", b, 0o600); err != nil {
			t.Fatal(err)
		}
		r, err := bolttable.OpenReadOnly(t.Context(), filepath.Join(private, "copies", "old-2"), storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDataFileOwnerOnly(t *testing.T) {
	for _, c := range []struct {
		name  string
		plant func(t *testing.T, path string)
		want  error
	}{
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
			await(t, done, "the open's return")
			fileErr(t, err, bolttable.FileData, "")
			if c.want != nil && !errors.Is(err, c.want) {
				t.Errorf("err = %v, want %v", err, c.want)
			}
			sameTree(t, dir, before)
			for _, e := range []struct {
				name string
				open func(t *testing.T, path string) error
			}{{openSteps[0].name, openSteps[0].open}, {openSteps[2].name, openSteps[2].open}} {
				done := make(chan error, 1)
				go func() { done <- e.open(t, path) }()
				err = await(t, done, e.name+"'s answer")
				fileErr(t, err, bolttable.FileData, "")
				if after := snapshot(t, dir); after["x.db"] != before["x.db"] {
					t.Errorf("%s changed the data path: %q, was %q", e.name, after["x.db"], before["x.db"])
				}
			}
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
