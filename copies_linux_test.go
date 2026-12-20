package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	gofilesafe "github.com/cplieger/go/filesafe"
	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

// gen is one install's generation: its ID and the part it copies.
const gen = "0123456789abcdef0123456789abcdef-app"

// usersRows is the users table's rows bucket of the tests' store schema.
func usersRows(tx *bbolt.Tx) *bbolt.Bucket {
	return tx.Bucket([]byte("app")).Bucket([]byte("app.users")).Bucket([]byte("r"))
}

// rawPut writes key and value into the closed store at path's users rows
// bucket through the engine.
func rawPut(t *testing.T, path, key, value string) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error { return usersRows(tx).Put([]byte(key), []byte(value)) })
}

// readsKey requires the store at path, opened read-only, to hold key with
// value in its users rows.
func readsKey(t *testing.T, path, key, value string) {
	t.Helper()
	db, err := returns2(t, "OpenReadOnly", func() (*bolttable.ReadDB, error) {
		return bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
	})
	if err != nil {
		t.Fatalf("OpenReadOnly(%s): %v", path, err)
	}
	defer func() { _ = returns(t, "the store's Close", func() error { return db.Close(closeContext(t)) }) }()
	err = returns(t, "the View", func() error {
		return db.View(t.Context(), func(r *bolttable.ReadTx) error {
			if got, ok := bolttable.TxGet(r, []byte(key)); !ok || string(got) != value {
				return fmt.Errorf("%s holds %q = %q (%v), want %q", path, key, got, ok, value)
			}
			return nil
		})
	})
	if err != nil {
		t.Error(err)
	}
}

func holdLock(t *testing.T, path string, logger *slog.Logger) *bolttable.Lock {
	t.Helper()
	l, err := returns2(t, "TryLockPath", func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, logger) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = returns(t, "the Lock's release", l.Release) })
	return l
}

func copiesOf(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "copies")
}

func workOf(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "work")
}

// plant writes name in dir at 0600 with its own name as its bytes.
func plant(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
		t.Fatal(err)
	}
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func takeCopy(t *testing.T, l *bolttable.Lock, generation string) bolttable.Copy {
	t.Helper()
	c, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), generation) })
	if err != nil {
		t.Fatalf("TakeCopy: %v", err)
	}
	return c
}

func wantEmptyWork(t *testing.T, path string) {
	t.Helper()
	if n := names(t, workOf(path)); len(n) != 0 {
		t.Errorf("work/ holds %v, want nothing", n)
	}
}

func countTouches(t *testing.T) (opens, syncs *int) {
	t.Helper()
	opens, syncs = new(int), new(int)
	t.Cleanup(bolttable.SetDirOpenHook(func(string) { *opens++ }))
	t.Cleanup(bolttable.SetSyncDir(func(string) error { *syncs++; return nil }))
	return opens, syncs
}

func TestCopyNamesAreNumbered(t *testing.T) {
	t.Run("names that do not parse are skipped and kept", func(t *testing.T) {
		path := newStore(t)
		copies := copiesOf(path)
		for _, n := range []string{"old-007", "old-x", "old-3-XYZ"} {
			plant(t, copies, n)
		}
		before := snapshot(t, copies)
		l := holdLock(t, path, nil)
		first := takeCopy(t, l, gen)
		second := takeCopy(t, l, gen)
		if first.N != 1 || filepath.Base(first.Path) != "old-1-"+gen {
			t.Errorf("first copy %d at %s, want old-1-%s", first.N, first.Path, gen)
		}
		if second.N != 2 || filepath.Base(second.Path) != "old-2-"+gen {
			t.Errorf("second copy %d at %s, want old-2-%s", second.N, second.Path, gen)
		}
		for _, c := range []bolttable.Copy{first, second} {
			if m := mode(t, c.Path); m.Perm() != 0o600 {
				t.Errorf("%s at %v, want 0600", c.Path, m)
			}
		}
		after := snapshot(t, copies)
		for name, was := range before {
			if after[name] != was {
				t.Errorf("%s changed: %q, was %q", name, after[name], was)
			}
		}
	})
	t.Run("an install's copy takes the next number of either kind", func(t *testing.T) {
		path := newStore(t)
		plant(t, copiesOf(path), "old-4")
		c := takeCopy(t, holdLock(t, path, nil), gen)
		if c.N != 5 || filepath.Base(c.Path) != "old-5-"+gen {
			t.Errorf("copy %d at %s, want old-5-%s", c.N, c.Path, gen)
		}
	})
	t.Run("a name planted at the next number is kept and refuses the publish", func(t *testing.T) {
		path := newStore(t)
		copies := copiesOf(path)
		l := holdLock(t, path, nil)
		t.Cleanup(bolttable.SetPublishHook(func(to string) {
			if strings.HasPrefix(filepath.Base(to), "old-") {
				plant(t, copies, filepath.Base(to))
			}
		}))
		_, err := l.TakeCopy(t.Context(), gen)
		planted := filepath.Join(copies, "old-1-"+gen)
		fileErr(t, err, bolttable.FileData, filepath.Join(".x.db.bolttable", "copies", filepath.Base(planted)))
		if !errors.Is(err, fs.ErrExist) {
			t.Errorf("err = %v, want fs.ErrExist", err)
		}
		if b, err := os.ReadFile(planted); err != nil || string(b) != "old-1-"+gen {
			t.Errorf("the planted name holds %q (%v), want it unchanged", b, err)
		}
	})
}

func TestPruneKeepsTheNewCopyWhateverTheClock(t *testing.T) {
	path := newStore(t)
	copies := copiesOf(path)
	ahead := time.Now().Add(24 * time.Hour)
	for _, n := range []string{"old-1", "old-2", "old-3"} {
		plant(t, copies, n)
		if err := os.Chtimes(filepath.Join(copies, n), ahead, ahead); err != nil {
			t.Fatal(err)
		}
	}
	l := holdLock(t, path, nil)
	c := takeCopy(t, l, gen)
	if err := l.PruneCopies(1); err != nil {
		t.Fatal(err)
	}
	if got := names(t, copies); !slices.Equal(got, []string{filepath.Base(c.Path)}) {
		t.Errorf("copies/ holds %v, want only the copy just taken, %s", got, filepath.Base(c.Path))
	}
}

func TestPruneTouchesOnlyCopies(t *testing.T) {
	path := newStore(t)
	dir := filepath.Dir(path)
	plant(t, dir, "x.db.old-1")
	plant(t, filepath.Join(dir, ".y.db.bolttable", "copies"), "old-1")
	plant(t, copiesOf(path), "old-01")
	plant(t, copiesOf(path), "notes")
	before := snapshot(t, dir)
	l := holdLock(t, path, nil)
	plant(t, copiesOf(path), "old-1")
	plant(t, copiesOf(path), "old-2")
	if err := l.PruneCopies(1); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(copiesOf(path), "old-2")); err != nil {
		t.Fatalf("the highest copy is gone: %v", err)
	}
	sameTree(t, dir, before)
}

func TestRecoveryCallsWithNothingToDoChangeNothing(t *testing.T) {
	calls := []struct {
		name string
		call func(l *bolttable.Lock) error
	}{
		{"InstallMark", func(l *bolttable.Lock) error {
			if rec, ok, err := l.InstallMark(); err != nil || ok || rec != nil {
				return fmt.Errorf("InstallMark = %q, %v, %w, want no mark", rec, ok, err)
			}
			return nil
		}},
		{"ClearInstall", (*bolttable.Lock).ClearInstall},
		{"ClearWork", (*bolttable.Lock).ClearWork},
		{"PruneCopies", func(l *bolttable.Lock) error { return l.PruneCopies(1) }},
	}
	fixtures := []struct {
		name string
		path func(t *testing.T) string
	}{
		{"no private directory", func(t *testing.T) string { return filepath.Join(t.TempDir(), "x.db") }},
		{"an empty private directory", func(t *testing.T) string {
			path := filepath.Join(t.TempDir(), "x.db")
			if err := os.Mkdir(privateOf(path), 0o700); err != nil {
				t.Fatal(err)
			}
			return path
		}},
		{"an idle store", newStore},
	}
	counted := func(t *testing.T, l *bolttable.Lock, call func(*bolttable.Lock) error) (int, error) {
		t.Helper()
		syncs := 0
		restore := bolttable.SetSyncDir(func(string) error { syncs++; return nil })
		defer restore()
		err := call(l)
		return syncs, err
	}
	for _, c := range calls {
		for _, f := range fixtures {
			t.Run(c.name+", "+f.name, func(t *testing.T) {
				path := f.path(t)
				l := holdLock(t, path, nil)
				before := snapshot(t, filepath.Dir(path))
				syncs, err := counted(t, l, c.call)
				for _, d := range []string{privateOf(path), workOf(path), copiesOf(path)} {
					if n := descriptorsOn(t, d); n != 0 {
						t.Errorf("%d descriptors left on %s, want 0", n, filepath.Base(d))
					}
				}
				if err != nil || syncs != 0 {
					t.Errorf("%s = %v after %d directory syncs, want nil and none", c.name, err, syncs)
				}
				sameTree(t, filepath.Dir(path), before)
			})
		}
		t.Run(c.name+", a private directory gone after its check", func(t *testing.T) {
			path := newStore(t)
			l := holdLock(t, path, nil)
			t.Cleanup(bolttable.SetDirOpenHook(func(rel string) {
				if rel == bolttable.PrivateDirName(filepath.Base(path)) {
					if err := os.RemoveAll(privateOf(path)); err != nil {
						t.Error(err)
					}
				}
			}))
			syncs, err := counted(t, l, c.call)
			if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FilePrivateDir || syncs != 0 {
				t.Errorf("%s = %v after %d directory syncs, want a *FileError for the private directory and none", c.name, err, syncs)
			}
			if _, err := os.Lstat(privateOf(path)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the private directory is back (%v), want it left absent", err)
			}
		})
	}
	t.Run("InstallMark of a standing mark", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		if err := l.MarkInstall([]byte("r")); err != nil {
			t.Fatal(err)
		}
		var rec []byte
		syncs, err := counted(t, l, func(l *bolttable.Lock) (err error) {
			rec, _, err = l.InstallMark()
			return err
		})
		if err != nil || string(rec) != "r" || syncs != 0 {
			t.Errorf("InstallMark = %q, %v after %d directory syncs, want the record and none", rec, err, syncs)
		}
	})
}

func TestRecoveryCallsUseOnlyTheChildrenTheyNeed(t *testing.T) {
	for _, child := range []struct {
		name  string
		spoil func(t *testing.T, dir string)
		mode  fs.FileMode // the child's mode after the call; 0 for absent
	}{
		{"missing", func(t *testing.T, dir string) {
			if err := os.Remove(dir); err != nil {
				t.Fatal(err)
			}
		}, 0},
		{"refused", func(t *testing.T, dir string) { chmod(t, dir, 0o755) }, fs.ModeDir | 0o755},
	} {
		wantChild := func(t *testing.T, dir string) {
			t.Helper()
			fi, err := os.Lstat(dir)
			switch {
			case child.mode == 0 && !errors.Is(err, fs.ErrNotExist):
				t.Errorf("%s: %v, want it absent", filepath.Base(dir), err)
			case child.mode != 0 && err != nil:
				t.Errorf("%s: %v, want it kept", filepath.Base(dir), err)
			case child.mode != 0 && fi.Mode() != child.mode:
				t.Errorf("%s has mode %v, want %v", filepath.Base(dir), fi.Mode(), child.mode)
			}
		}
		t.Run("a standing mark with work and copies "+child.name, func(t *testing.T) {
			path := newStore(t)
			l := holdLock(t, path, nil)
			if err := l.MarkInstall([]byte("r")); err != nil {
				t.Fatal(err)
			}
			child.spoil(t, workOf(path))
			child.spoil(t, copiesOf(path))
			before := snapshot(t, filepath.Dir(path))
			if rec, ok, err := l.InstallMark(); err != nil || !ok || string(rec) != "r" {
				t.Errorf("InstallMark = %q, %v, %v, want the record", rec, ok, err)
			}
			sameTree(t, filepath.Dir(path), before)
			if err := l.ClearInstall(); err != nil {
				t.Errorf("ClearInstall = %v, want nil", err)
			}
			if _, err := os.Lstat(filepath.Join(privateOf(path), "install.mark")); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the mark stands (%v), want it removed", err)
			}
			wantChild(t, workOf(path))
			wantChild(t, copiesOf(path))
		})
		t.Run("PruneCopies with work "+child.name, func(t *testing.T) {
			path := newStore(t)
			l := holdLock(t, path, nil)
			plant(t, copiesOf(path), "old-1")
			plant(t, copiesOf(path), "old-2")
			child.spoil(t, workOf(path))
			if err := l.PruneCopies(1); err != nil {
				t.Errorf("PruneCopies = %v, want nil", err)
			}
			if got := names(t, copiesOf(path)); !slices.Equal(got, []string{"old-2"}) {
				t.Errorf("copies/ holds %v, want only old-2", got)
			}
			wantChild(t, workOf(path))
		})
	}
	t.Run("ClearWork with no work directory", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		if err := os.Remove(workOf(path)); err != nil {
			t.Fatal(err)
		}
		temps := []string{filepath.Join(privateOf(path), gofilesafe.TempName()), filepath.Join(copiesOf(path), gofilesafe.TempName())}
		for _, temp := range temps {
			plant(t, filepath.Dir(temp), filepath.Base(temp))
		}
		plant(t, copiesOf(path), "old-1")
		if err := l.ClearWork(); err != nil {
			t.Errorf("ClearWork = %v, want nil", err)
		}
		for _, temp := range temps {
			if _, err := os.Lstat(temp); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("the temporary in %s stays (%v), want it removed", filepath.Base(filepath.Dir(temp)), err)
			}
		}
		if got := names(t, copiesOf(path)); !slices.Equal(got, []string{"old-1"}) {
			t.Errorf("copies/ holds %v, want only old-1", got)
		}
		if _, err := os.Lstat(workOf(path)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("work/ is there (%v), want it left absent", err)
		}
	})
	t.Run("ClearWork with copies refused after work opened", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		if err := os.Remove(copiesOf(path)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), copiesOf(path)); err != nil {
			t.Fatal(err)
		}
		fileErr(t, l.ClearWork(), bolttable.FilePrivateDir, filepath.Join(".x.db.bolttable", "copies"))
		for _, d := range []string{privateOf(path), workOf(path), copiesOf(path)} {
			if n := descriptorsOn(t, d); n != 0 {
				t.Errorf("%d descriptors left on %s, want 0", n, filepath.Base(d))
			}
		}
	})
}

func TestCopiesListsNewestFirst(t *testing.T) {
	path := newStore(t)
	copies := copiesOf(path)
	at := map[string]time.Time{}
	for i, n := range []string{"old-1", "old-2-" + gen, "old-3", "old-01", "old-2.tmp", "old-3-XYZ"} {
		plant(t, copies, n)
		mt := time.Date(2026, 12, 1, 10, i, 0, 0, time.FixedZone("CET", 3600))
		if err := os.Chtimes(filepath.Join(copies, n), mt, mt); err != nil {
			t.Fatal(err)
		}
		at[n] = mt.UTC()
	}
	got, err := bolttable.Copies(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []bolttable.Copy{
		{Path: filepath.Join(copies, "old-3"), N: 3, Taken: at["old-3"]},
		{Path: filepath.Join(copies, "old-2-"+gen), N: 2, Generation: gen, Taken: at["old-2-"+gen]},
		{Path: filepath.Join(copies, "old-1"), N: 1, Taken: at["old-1"]},
	}
	if !slices.EqualFunc(got, want, func(a, b bolttable.Copy) bool {
		return a.Path == b.Path && a.N == b.N && a.Generation == b.Generation && a.Taken.Equal(b.Taken) && a.Taken.Location() == time.UTC
	}) {
		t.Errorf("Copies = %+v, want %+v", got, want)
	}

	t.Run("a path with no private directory", func(t *testing.T) {
		dir := t.TempDir()
		got, err := bolttable.Copies(filepath.Join(dir, "x.db"), nil)
		if err != nil || len(got) != 0 {
			t.Errorf("Copies = %v, %v, want none", got, err)
		}
		if n := names(t, dir); len(n) != 0 {
			t.Errorf("Copies created %v", n)
		}
	})
	t.Run("a copies directory gone after its check", func(t *testing.T) {
		path := newStore(t)
		plant(t, copiesOf(path), "old-1")
		gone := filepath.Join(bolttable.PrivateDirName(filepath.Base(path)), "copies")
		t.Cleanup(bolttable.SetDirOpenHook(func(rel string) {
			if rel == gone {
				if err := os.RemoveAll(copiesOf(path)); err != nil {
					t.Error(err)
				}
			}
		}))
		got, err := bolttable.Copies(path, nil)
		if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FilePrivateDir || len(got) != 0 {
			t.Errorf("Copies = %v, %v, want no copy and a *FileError for the private directory", got, err)
		}
	})
}

// stageStore puts a closed, synced store holding key at a fresh WorkFile
// name of l and answers that name.
func stageStore(t *testing.T, l *bolttable.Lock, key string) string {
	t.Helper()
	name, err := l.WorkFile("restore")
	if err != nil {
		t.Fatal(err)
	}
	stageAt(t, name, key)
	return name
}

// stageAt writes a synced, closed store holding key at the new name.
func stageAt(t *testing.T, name, key string) {
	t.Helper()
	src := newStore(t)
	rawPut(t, src, key, "staged")
	b, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

var workName = regexp.MustCompile(`^restore-[0-9a-f]{16}$`)

func TestLockInstall(t *testing.T) {
	t.Run("WorkFile answers a fresh name and creates no file", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		a, err := l.WorkFile("restore")
		if err != nil {
			t.Fatal(err)
		}
		b, err := l.WorkFile("restore")
		if err != nil {
			t.Fatal(err)
		}
		if filepath.Dir(a) != workOf(path) || !workName.MatchString(filepath.Base(a)) || a == b {
			t.Errorf("WorkFile = %s then %s, want two fresh work/restore-<16 hex> names", a, b)
		}
		wantEmptyWork(t, path)
		for _, kind := range []string{"", "Restore", "re1", "re-x", strings.Repeat("a", 17)} {
			if _, err := l.WorkFile(kind); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("WorkFile(%q) = %v, want ErrMisuse", kind, err)
			}
		}
		if _, err := l.WorkFile(strings.Repeat("a", 16)); err != nil {
			t.Errorf("WorkFile of a 16-byte kind: %v", err)
		}
	})
	t.Run("Install puts the staged store at the path", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		name := stageStore(t, l, "new")
		if err := l.Install(filepath.Base(name)); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the staged name stands after Install (%v)", err)
		}
		readsKey(t, path, "new", "staged")
	})
	t.Run("refused names rename nothing", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		staged := stageStore(t, l, "new")
		plant(t, workOf(path), "notes")
		dir, err := l.WorkFile("restore")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, filepath.Dir(path))
		opens, syncs := countTouches(t)
		for _, name := range []string{staged, "notes", filepath.Join(workOf(path), "notes"), "y.db", "../" + filepath.Base(staged), "", "restore-0123456789abcde", "restore-0123456789abcdef0", "restore-0123456789ABCDEF", "restore-0123456789abcdeg", strings.Repeat("a", 17) + "-0123456789abcdef"} {
			*opens, *syncs = 0, 0
			if err := l.Install(name); !errors.Is(err, bolttable.ErrMisuse) || *opens != 0 || *syncs != 0 {
				t.Errorf("Install(%q) = %v after %d directory opens and %d syncs, want ErrMisuse and none", name, err, *opens, *syncs)
			}
		}
		if err := l.Install(filepath.Base(dir)); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Install of a directory = %v, want ErrMisuse", err)
		}
		sameTree(t, filepath.Dir(path), before)
	})
	t.Run("a name work does not hold", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		stageStore(t, l, "new")
		missing, err := l.WorkFile("restore")
		if err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, filepath.Dir(path))
		err = l.Install(filepath.Base(missing))
		if !errors.Is(err, fs.ErrNotExist) || errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Install of a missing name = %v, want fs.ErrNotExist and no ErrMisuse", err)
		}
		fileErr(t, err, bolttable.FileReplace, filepath.Join(".x.db.bolttable", "work", filepath.Base(missing)))
		sameTree(t, filepath.Dir(path), before)
	})
	t.Run("a DB open under the Lock", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		staged, err := l.WorkFile("restore")
		if err != nil {
			t.Fatal(err)
		}
		o := storeOptions()
		o.Lock = l
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		stageAt(t, staged, "new")
		before := snapshot(t, filepath.Dir(path))
		opens, syncs := countTouches(t)
		if err := l.Install(filepath.Base(staged)); !errors.Is(err, bolttable.ErrMisuse) || *opens != 0 || *syncs != 0 {
			t.Errorf("Install under an open DB = %v after %d directory opens and %d syncs, want ErrMisuse and none", err, *opens, *syncs)
		}
		sameTree(t, filepath.Dir(path), before)
		closeDB(t, db)
	})
	t.Run("a released Lock", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		name := stageStore(t, l, "new")
		if err := l.Release(); err != nil {
			t.Fatal(err)
		}
		if err := l.Install(filepath.Base(name)); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Install after Release = %v, want ErrMisuse", err)
		}
		if _, err := l.WorkFile("restore"); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("WorkFile after Release = %v, want ErrMisuse", err)
		}
	})
}

// The Install arm of TestReplaceSyncsBothDirectories: the parent and
// work/ are synced after the rename; a failed parent sync answers FileSync
// with the new file standing; a failed work/ sync is logged.
func TestReplaceSyncsBothDirectoriesInstall(t *testing.T) {
	t.Run("both directories synced after the rename", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		name := stageStore(t, l, "new")
		syncs := recordSyncs(t)
		var after []string
		syncs.at = func(dir string) {
			if _, err := os.Lstat(name); errors.Is(err, fs.ErrNotExist) {
				after = append(after, dir)
			}
		}
		if err := l.Install(filepath.Base(name)); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(after, []string{filepath.Dir(path), workOf(path)}) {
			t.Errorf("syncs after the rename %v, want the parent then work/", after)
		}
	})
	t.Run("a failed parent sync answers FileSync after the rename", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		name := stageStore(t, l, "new")
		syncs := recordSyncs(t)
		syncs.at = func(dir string) {
			if _, err := os.Lstat(name); errors.Is(err, fs.ErrNotExist) && dir == filepath.Dir(path) {
				syncs.fail[dir] = syscall.EIO
			}
		}
		err := l.Install(filepath.Base(name))
		fileErr(t, err, bolttable.FileSync, "")
		if !errors.Is(err, syscall.EIO) {
			t.Errorf("err = %v, want EIO", err)
		}
		readsKey(t, path, "new", "staged")
	})
	t.Run("a failed work sync is logged and refuses nothing", func(t *testing.T) {
		path := newStore(t)
		rec, logger := newRecorder()
		stray, def := newRecorder()
		setDefaultLogger(t, def)
		l := holdLock(t, path, logger)
		name := stageStore(t, l, "new")
		syncs := recordSyncs(t)
		syncs.fail[workOf(path)] = syscall.EIO
		if err := l.Install(filepath.Base(name)); err != nil {
			t.Fatal(err)
		}
		r := rec.all()
		if len(r) != 1 || r[0].Message != "bolttable.work.sync_failed" || r[0].Level != slog.LevelWarn {
			t.Errorf("records %v on the Lock's logger, want one bolttable.work.sync_failed warning", r)
		}
		if s := stray.all(); len(s) != 0 {
			t.Errorf("records %v on slog.Default, want none", s)
		}
		readsKey(t, path, "new", "staged")
	})
}

func TestInstallMarkRefusesOpens(t *testing.T) {
	path := newStore(t)
	dir := filepath.Dir(path)
	priv := filepath.Join(dir, ".x.db.bolttable")
	markPath := filepath.Join(priv, "install.mark")
	l := holdLock(t, path, nil)
	plant(t, workOf(path), "restore-0123456789abcdef")
	record := []byte("install 0123456789abcdef0123456789abcdef")

	syncs := recordSyncs(t)
	syncs.at = func(d string) {
		if _, err := os.Lstat(markPath); d == workOf(path) && err == nil {
			t.Error("work/ was synced after the mark was published")
		}
	}
	if err := l.MarkInstall(record); err != nil {
		t.Fatal(err)
	}
	if got := syncs.synced(); len(got) < 2 || got[len(got)-2] != workOf(path) || got[len(got)-1] != priv {
		t.Errorf("syncs %v, want work/ then, after the link, the private directory", got)
	}
	syncs.at = nil
	if m := mode(t, markPath); m.Perm() != 0o600 || !m.IsRegular() {
		t.Errorf("the mark is %v, want a 0600 file", m)
	}
	got, ok, err := l.InstallMark()
	if err != nil || !ok || string(got) != string(record) {
		t.Errorf("InstallMark = %q, %v, %v, want the record", got, ok, err)
	}
	if err := l.MarkInstall(record); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("a second MarkInstall = %v, want ErrMisuse", err)
	}

	before := snapshot(t, workOf(path))
	o := storeOptions()
	o.Lock = l
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
	closeIfOpen(t, db)
	fileErr(t, err, bolttable.FileInstall, filepath.Join(".x.db.bolttable", "install.mark"))
	db, err = bolttable.Create(t.Context(), path, storeSchema(t), o, nil)
	closeIfOpen(t, db)
	fileErr(t, err, bolttable.FileInstall, filepath.Join(".x.db.bolttable", "install.mark"))
	sameTree(t, workOf(path), before)
	r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
	if err != nil {
		t.Errorf("OpenReadOnly beside the mark: %v", err)
	} else {
		_ = r.Close(closeContext(t))
	}

	syncs.at = func(d string) {
		if _, err := os.Lstat(markPath); d == dir && err != nil {
			t.Error("the parent was synced after the mark was removed")
		}
	}
	if err := l.ClearInstall(); err != nil {
		t.Fatal(err)
	}
	if got := syncs.synced(); len(got) < 2 || !slices.Equal(got[len(got)-2:], []string{dir, priv}) {
		t.Errorf("ClearInstall syncs %v, want the parent, then after the removal the private directory", got)
	}
	syncs.at = nil
	if _, ok, err := l.InstallMark(); ok || err != nil {
		t.Errorf("InstallMark after ClearInstall = %v, %v, want none", ok, err)
	}
	if err := l.ClearInstall(); err != nil {
		t.Errorf("ClearInstall with no mark = %v, want nil", err)
	}
	db, err = bolttable.Open(t.Context(), path, storeSchema(t), o)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	wantEmptyWork(t, path)

	t.Run("a record over 4 KiB", func(t *testing.T) {
		if err := l.MarkInstall(make([]byte, 4097)); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("MarkInstall of 4097 bytes = %v, want ErrMisuse", err)
		}
		if _, err := os.Lstat(markPath); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("a refused record left a mark (%v)", err)
		}
		if err := l.MarkInstall(make([]byte, 4096)); err != nil {
			t.Errorf("MarkInstall of 4096 bytes: %v", err)
		}
	})
}

func TestTakeCopyGeneration(t *testing.T) {
	t.Run("one generation over two stores", func(t *testing.T) {
		x, y := newStore(t), newStore(t)
		rawPut(t, x, "k", "x")
		rawPut(t, y, "k", "y")
		plant(t, copiesOf(x), "old-1")
		cx := takeCopy(t, holdLock(t, x, nil), gen)
		cy := takeCopy(t, holdLock(t, y, nil), gen)
		if cx.Generation != gen || cy.Generation != gen || filepath.Base(cx.Path) != "old-2-"+gen || filepath.Base(cy.Path) != "old-1-"+gen {
			t.Errorf("copies %+v and %+v, want old-2-%s and old-1-%s", cx, cy, gen, gen)
		}
		readsKey(t, cx.Path, "k", "x")
		readsKey(t, cy.Path, "k", "y")
		if _, err := os.Lstat(filepath.Join(copiesOf(x), "old-1")); err != nil {
			t.Errorf("TakeCopy removed an older copy: %v", err)
		}
		wantEmptyWork(t, x)
		wantEmptyWork(t, y)
	})
	t.Run("PruneCopies keeps the highest numbers of either kind", func(t *testing.T) {
		path := newStore(t)
		copies := copiesOf(path)
		for _, n := range []string{"old-1", "old-2-" + gen, "old-3", "old-4-" + gen} {
			plant(t, copies, n)
		}
		l := holdLock(t, path, nil)
		before := snapshot(t, copies)
		if err := l.PruneCopies(-1); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("PruneCopies(-1) = %v, want ErrMisuse", err)
		}
		sameTree(t, copies, before)
		if err := l.PruneCopies(2); err != nil {
			t.Fatal(err)
		}
		if got := names(t, copies); !slices.Equal(got, []string{"old-3", "old-4-" + gen}) {
			t.Errorf("after PruneCopies(2) copies/ holds %v", got)
		}
		if err := l.PruneCopies(0); err != nil {
			t.Fatal(err)
		}
		if got := names(t, copies); !slices.Equal(got, []string{"old-4-" + gen}) {
			t.Errorf("after PruneCopies(0) copies/ holds %v", got)
		}
	})
	t.Run("a live file that does not open publishes nothing", func(t *testing.T) {
		for _, c := range []struct {
			name  string
			store func(t *testing.T) string
			want  error
		}{
			{"damaged", func(t *testing.T) string {
				path := newStore(t)
				breakRootPage(t, path)
				return path
			}, bolttable.ErrInvalidFile},
			{"a newer layout", func(t *testing.T) string {
				return createAtLayout(t, bolttable.ServedLayout+1)
			}, bolttable.ErrNewerBuild},
			{"an earlier layout", func(t *testing.T) string {
				return createAtLayout(t, bolttable.ServedLayout-1)
			}, bolttable.ErrFormat},
		} {
			t.Run(c.name, func(t *testing.T) {
				path := c.store(t)
				l := holdLock(t, path, nil)
				plant(t, copiesOf(path), "old-1")
				before := snapshot(t, copiesOf(path))
				if _, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) }); !errors.Is(err, c.want) {
					t.Errorf("TakeCopy = %v, want %v", err, c.want)
				}
				sameTree(t, copiesOf(path), before)
				wantEmptyWork(t, path)
			})
		}
	})
	t.Run("a generation outside its grammar", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		for _, g := range []string{
			"", "app", "0123456789abcdef0123456789abcdef", "0123456789abcdef0123456789abcdef-",
			"0123456789ABCDEF0123456789abcdef-app", "0123456789abcdef0123456789abcde-app",
			"0123456789abcdef0123456789abcdef-settings1", "0123456789abcdef0123456789abcdef-abcdefghi",
			"0123456789abcdef0123456789abcdef-a/b",
		} {
			if _, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), g) }); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("TakeCopy(%q) = %v, want ErrMisuse", g, err)
			}
		}
		if n := names(t, copiesOf(path)); len(n) != 0 {
			t.Errorf("copies/ holds %v", n)
		}
	})
	t.Run("a DB open under the Lock", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		o := storeOptions()
		o.Lock = l
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, storeSchema(t), o) })
		if err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, filepath.Dir(path))
		opens, syncs := countTouches(t)
		if _, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) }); !errors.Is(err, bolttable.ErrMisuse) || *opens != 0 || *syncs != 0 {
			t.Errorf("TakeCopy under an open DB = %v after %d directory opens and %d syncs, want ErrMisuse and none", err, *opens, *syncs)
		}
		sameTree(t, filepath.Dir(path), before)
		wantEmptyWork(t, path)
		closeDB(t, db)
	})
	t.Run("the space preflight", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		var free int64 = 1
		var dirs []string
		t.Cleanup(bolttable.SetFreeSpace(func(dir string) (int64, error) {
			dirs = append(dirs, dir)
			return free, nil
		}))
		_, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) })
		var se *bolttable.SpaceError
		if !errors.As(err, &se) || !errors.Is(err, bolttable.ErrNoSpace) {
			t.Fatalf("TakeCopy with 1 byte free = %v, want a *SpaceError", err)
		}
		if se.Op != "install" || se.Free != 1 || se.Need <= 1 || se.Err != nil {
			t.Errorf("SpaceError %+v, want Op install, Free 1, no Err", se)
		}
		if !slices.Equal(dirs, []string{workOf(path)}) {
			t.Errorf("free space read for %v, want work/ once", dirs)
		}
		need := se.Need
		free = need - 1
		if _, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) }); !errors.As(err, &se) || se.Need != need || se.Free != need-1 {
			t.Errorf("TakeCopy one byte short = %v, want a *SpaceError with Need %d", err, need)
		}
		wantEmptyWork(t, path)
		if n := names(t, copiesOf(path)); len(n) != 0 {
			t.Errorf("copies/ holds %v", n)
		}
		free = need
		takeCopy(t, l, gen)
	})
	t.Run("a write out of space", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		reads := 0
		t.Cleanup(bolttable.SetFreeSpace(func(string) (int64, error) {
			reads++
			if reads == 1 {
				return 1 << 40, nil
			}
			return 7, nil
		}))
		t.Cleanup(bolttable.SetCopyCommitHook(func(int) error { return syscall.ENOSPC }))
		_, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) })
		var se *bolttable.SpaceError
		if !errors.As(err, &se) || !errors.Is(err, syscall.ENOSPC) || se.Free != 7 || se.Op != "install" {
			t.Errorf("TakeCopy = %v, want a *SpaceError wrapping ENOSPC with Free read again", err)
		}
		wantEmptyWork(t, path)
		if n := names(t, copiesOf(path)); len(n) != 0 {
			t.Errorf("copies/ holds %v", n)
		}
	})
	t.Run("the copy engine's open out of space", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		reads := 0
		t.Cleanup(bolttable.SetFreeSpace(func(string) (int64, error) {
			reads++
			if reads == 1 {
				return 1 << 40, nil
			}
			return 7, nil
		}))
		t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
			if o.ReadOnly {
				return bbolt.Open(path, mode, o)
			}
			f, err := o.OpenFile(path, os.O_RDWR, mode)
			if err != nil {
				return nil, err
			}
			_ = f.Close()
			return nil, syscall.EDQUOT
		}))
		_, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) })
		var se *bolttable.SpaceError
		if !errors.As(err, &se) || !errors.Is(err, syscall.EDQUOT) || se.Free != 7 || se.Op != "install" {
			t.Errorf("TakeCopy = %v, want a *SpaceError wrapping EDQUOT with Free read again", err)
		}
		wantEmptyWork(t, path)
		if n := names(t, copiesOf(path)); len(n) != 0 {
			t.Errorf("copies/ holds %v", n)
		}
	})
	t.Run("the copy engine's open answers an engine error beside ENOSPC", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
			if o.ReadOnly {
				return bbolt.Open(path, mode, o)
			}
			f, err := o.OpenFile(path, os.O_RDWR, mode)
			if err != nil {
				return nil, err
			}
			_ = f.Close()
			return nil, errors.Join(bolterrors.ErrInvalidMapping, syscall.ENOSPC)
		}))
		_, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) })
		var se *bolttable.SpaceError
		if !errors.As(err, &se) || !errors.Is(err, syscall.ENOSPC) || !errors.Is(err, bolttable.ErrInternal) || errors.Is(err, bolterrors.ErrInvalidMapping) {
			t.Errorf("TakeCopy = %v, want a *SpaceError over ErrInternal and ENOSPC, the engine's sentinel as text", err)
		} else if !strings.Contains(se.Err.Error(), "open the engine: "+bolterrors.ErrInvalidMapping.Error()) {
			t.Errorf("the *SpaceError's Err = %v, want the operation's and the engine sentinel's words", se.Err)
		}
		wantEmptyWork(t, path)
	})
	t.Run("another write failure names no path", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		t.Cleanup(bolttable.SetCopyCommitHook(func(int) error { return syscall.EIO }))
		_, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) })
		var se *bolttable.SpaceError
		if !errors.Is(err, syscall.EIO) || errors.As(err, &se) || strings.Contains(fmt.Sprint(err), filepath.Dir(path)) {
			t.Errorf("TakeCopy = %v, want EIO naming no path, no *SpaceError", err)
		}
		wantEmptyWork(t, path)
	})
	t.Run("a copy commit whose rollback panics", func(t *testing.T) {
		var failed error = syscall.EIO
		for _, c := range []struct {
			name   string
			commit func(int) error
			is     []error
			panics []any
			errno  error // the *SpaceError's Err; nil for none
		}{
			{"an error", func(int) error { return failed }, []error{failed}, []any{"engine rollback"}, nil},
			{"a panic", func(int) error { panic("copy commit") }, nil, []any{"copy commit", "engine rollback"}, nil},
			{"ENOSPC", func(int) error { return syscall.ENOSPC }, []error{bolttable.ErrNoSpace}, []any{"engine rollback"}, syscall.ENOSPC},
		} {
			t.Run("a commit that answers "+c.name, func(t *testing.T) {
				path := newStore(t)
				l := boundedLock(t, path)
				restoreCommit := bolttable.SetCopyCommitHook(c.commit)
				restoreRollback := bolttable.SetRollbackPanicFirst()
				restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
				t.Cleanup(restore)
				_, err := returns2(t, "TakeCopy's answer after closing a copy engine whose rollback panicked", func() (bolttable.Copy, error) {
					return l.TakeCopy(t.Context(), gen)
				})
				restore()
				wantPanicked(t, "TakeCopy", err, c.is, c.panics)
				var errno error
				if se, ok := errors.AsType[*bolttable.SpaceError](err); ok {
					errno = se.Err
				}
				if errno != c.errno { //nolint:errorlint // the errno itself, never a chain
					t.Errorf("TakeCopy's *SpaceError holds %v, want %v", errno, c.errno)
				}
				wantEmptyWork(t, path)
				if n := descriptorsUnder(t, workOf(path)); n != 0 {
					t.Errorf("%d descriptors still open under work/", n)
				}
				retakeCopy(t, l)
			})
		}
	})
	t.Run("a copy commit whose rollback ends the goroutine", func(t *testing.T) {
		path := newStore(t)
		l := boundedLock(t, path)
		restoreCommit := bolttable.SetCopyCommitHook(func(int) error { return syscall.EIO })
		restoreRollback := bolttable.SetRollbackGoexitFirst()
		restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit() })
		t.Cleanup(restore)
		exitsUnanswered(t, "TakeCopy", func() { _, _ = l.TakeCopy(t.Context(), gen) })
		restore()
		wantEmptyWork(t, path)
		if n := descriptorsUnder(t, workOf(path)); n != 0 {
			t.Errorf("%d descriptors still open under work/: the copy's engine kept its descriptor", n)
		}
		retakeCopy(t, l)
	})
	for _, c := range []struct {
		name  string
		close int32 // the engine close, in order, whose hook ends the goroutine
	}{{"the copy's engine", 1}, {"the source engine", 2}} {
		t.Run("a close hook of "+c.name+" that ends the goroutine", func(t *testing.T) {
			path := newStore(t)
			l := boundedLock(t, path)
			var closes atomic.Int32
			restore := sync.OnceFunc(bolttable.SetEngineClose(func(err error) error {
				if closes.Add(1) == c.close {
					runtime.Goexit()
				}
				return err
			}))
			t.Cleanup(restore)
			exitsUnanswered(t, "TakeCopy", func() { _, _ = l.TakeCopy(t.Context(), gen) })
			restore()
			if n := descriptorsOn(t, path) + descriptorsUnder(t, workOf(path)); n != 0 {
				t.Errorf("%d descriptors still open on the store or under work/: the hook ran before the engine's close", n)
			}
			retakeCopy(t, l)
		})
	}
}

// boundedLock takes path's Lock, released when the test ends inside the
// watchdog: a copy stuck in its engine's close keeps the Lock busy.
func boundedLock(t *testing.T, path string) *bolttable.Lock {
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
	return l
}

// retakeCopy takes a copy under l after a failed or ended one, bounded:
// a regression that strands the Lock's state blocks this call, not the
// test.
func retakeCopy(t *testing.T, l *bolttable.Lock) {
	t.Helper()
	if _, err := returns2(t, "the next TakeCopy under the same Lock", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) }); err != nil {
		t.Fatalf("the next TakeCopy: %v", err)
	}
}

// endingContext is a context whose Done closes at end; Err then answers
// context.Canceled, or panics with the context when panics is set.
type endingContext struct {
	context.Context
	done   chan struct{}
	panics bool
}

func (c *endingContext) Done() <-chan struct{} { return c.done }

func (c *endingContext) Err() error {
	select {
	case <-c.done:
		if c.panics {
			panic(c)
		}
		return context.Canceled
	default:
		return nil
	}
}

func TestTakeCopyEndsWithItsContext(t *testing.T) {
	for _, c := range []struct {
		name   string
		panics bool
		rows   uint64 // of 1 MiB each: 20 take the copy past one commit, so its walk begins a second transaction; 1 ends it in its pending file's commit
	}{
		{"an Err that answers context.Canceled, in the walk", false, 20},
		{"an Err that panics, in the walk", true, 20},
		{"an Err that answers context.Canceled, in the pending file's commit", false, 1},
		{"an Err that panics, in the pending file's commit", true, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := newStore(t)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				v := make([]byte, 1<<20)
				for k := range c.rows {
					if err := usersRows(tx).Put(rowKey(k), v); err != nil {
						return err
					}
				}
				return nil
			})
			l := holdLock(t, path, nil)
			ctx := &endingContext{Context: context.Background(), done: make(chan struct{}), panics: c.panics}
			commits := 0
			t.Cleanup(bolttable.SetCopyCommitHook(func(n int) error {
				if commits = n; n == 1 {
					close(ctx.done)
				}
				return nil
			}))
			var err error
			v := panicValue(func() { _, err = l.TakeCopy(ctx, gen) })
			wantPanic, wantErr := any(nil), context.Canceled
			if c.panics {
				wantPanic, wantErr = ctx, nil
			}
			if v != wantPanic || !errors.Is(err, wantErr) {
				t.Errorf("TakeCopy = %v, panic %v; want %v, panic %v", err, v, wantErr, wantPanic)
			}
			if commits != 1 {
				t.Errorf("the copy made %d commits, want none after the one that ended its context", commits)
			}
			if n := names(t, copiesOf(path)); len(n) != 0 {
				t.Errorf("copies/ holds %v after the context ended", n)
			}
			wantEmptyWork(t, path)
		})
	}
}

func TestClearWorkUnderLease(t *testing.T) {
	path := newStore(t)
	l := holdLock(t, path, nil)
	if err := l.MarkInstall([]byte("record")); err != nil {
		t.Fatal(err)
	}
	plant(t, copiesOf(path), "old-1")
	plant(t, workOf(path), "restore-0123456789abcdef")
	plant(t, filepath.Join(workOf(path), "tree", "deeper"), "f")
	keep := filepath.Join(filepath.Dir(path), ".x.db.bolttable")
	if err := l.ClearWork(); err != nil {
		t.Fatal(err)
	}
	wantEmptyWork(t, path)
	if got := names(t, keep); !slices.Equal(got, []string{"copies", "install.mark", "work"}) {
		t.Errorf("the private directory holds %v", got)
	}
	if got := names(t, copiesOf(path)); !slices.Equal(got, []string{"old-1"}) {
		t.Errorf("copies/ holds %v", got)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if err := l.ClearWork(); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("ClearWork after Release = %v, want ErrMisuse", err)
	}
}

func TestAdoptedLockRefusesWorkAndMarkCalls(t *testing.T) {
	calls := []struct {
		name string
		call func(l *bolttable.Lock) error
	}{
		{"WorkFile", func(l *bolttable.Lock) error {
			_, err := l.WorkFile("stage")
			return err
		}},
		{"MarkInstall", func(l *bolttable.Lock) error { return l.MarkInstall([]byte("r")) }},
		{"ClearInstall", (*bolttable.Lock).ClearInstall},
		{"ClearWork", (*bolttable.Lock).ClearWork},
	}
	holders := []struct {
		name string
		hold func(t *testing.T, path string, l *bolttable.Lock)
	}{
		{"an open DB", holdWithDB},
		{"a serving Live", func(t *testing.T, path string, l *bolttable.Lock) {
			o := storeOptions()
			o.Lock = l
			if err := newLive(t, path, storeSchema(t), o).Open(t.Context()); err != nil {
				t.Fatal(err)
			}
		}},
	}
	refused := func(t *testing.T, name string, l *bolttable.Lock, call func(*bolttable.Lock) error) {
		t.Helper()
		opens, syncs := countTouches(t)
		if err := call(l); !errors.Is(err, bolttable.ErrMisuse) || *opens != 0 || *syncs != 0 {
			t.Errorf("%s = %v after %d directory opens and %d syncs, want ErrMisuse and none", name, err, *opens, *syncs)
		}
	}
	for _, h := range holders {
		for _, c := range calls {
			t.Run(c.name+" under "+h.name, func(t *testing.T) {
				path := newStore(t)
				l := holdLock(t, path, nil)
				h.hold(t, path, l)
				plant(t, workOf(path), "restore-0123456789abcdef")
				before := snapshot(t, filepath.Dir(path))
				refused(t, c.name, l, c.call)
				sameTree(t, filepath.Dir(path), before)
			})
		}
	}
	for _, c := range calls {
		t.Run(c.name+" under an open DB whose private directory is gone", func(t *testing.T) {
			path := newStore(t)
			l := holdLock(t, path, nil)
			holdWithDB(t, path, l)
			if err := os.RemoveAll(privateOf(path)); err != nil {
				t.Fatal(err)
			}
			before := snapshot(t, filepath.Dir(path))
			refused(t, c.name, l, c.call)
			sameTree(t, filepath.Dir(path), before)
		})
	}
	t.Run("ClearInstall while a Live starts over a standing mark", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		if err := l.MarkInstall([]byte("r")); err != nil {
			t.Fatal(err)
		}
		o := storeOptions()
		o.Lock = l
		lv, err := bolttable.NewLive(t.Context(), path, storeSchema(t), o)
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, lv)
		kept := func(t *testing.T) {
			t.Helper()
			if rec, ok, err := l.InstallMark(); err != nil || !ok || string(rec) != "r" {
				t.Errorf("InstallMark = %q, %v, %v, want the mark kept", rec, ok, err)
			}
		}
		during := false
		t.Cleanup(bolttable.SetOpenStepHook(func(step string) error {
			if step == "lease" {
				during = true
				refused(t, "ClearInstall during the Live's start-up", l, (*bolttable.Lock).ClearInstall)
				kept(t)
			}
			return nil
		}))
		err = lv.Open(t.Context())
		if fe, ok := errors.AsType[*bolttable.FileError](err); !ok || fe.Check != bolttable.FileInstall || !during {
			t.Fatalf("Open over a standing mark = %v after the lease step ran %v, want a *FileError with FileInstall after it", err, during)
		}
		refused(t, "ClearInstall after the failed start-up", l, (*bolttable.Lock).ClearInstall)
		kept(t)
		if err := lv.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if err := l.ClearInstall(); err != nil {
			t.Errorf("ClearInstall after the Live's Close = %v, want nil", err)
		}
		if _, ok, err := l.InstallMark(); err != nil || ok {
			t.Errorf("InstallMark after ClearInstall = %v, %v, want no mark", ok, err)
		}
	})
	t.Run("InstallMark and PruneCopies under an open DB", func(t *testing.T) {
		path := newStore(t)
		l := holdLock(t, path, nil)
		old := takeCopy(t, l, gen)
		newest := takeCopy(t, l, gen)
		holdWithDB(t, path, l)
		if rec, ok, err := l.InstallMark(); err != nil || ok || rec != nil {
			t.Errorf("InstallMark = %q, %v, %v, want no mark and nil", rec, ok, err)
		}
		if err := l.PruneCopies(1); err != nil {
			t.Errorf("PruneCopies = %v, want nil", err)
		}
		if got, err := bolttable.Copies(path, nil); err != nil || len(got) != 1 || got[0].N != newest.N || newest.N <= old.N {
			t.Errorf("Copies after PruneCopies(1) = %+v, %v, want only copy %d (of %d and %d)", got, err, newest.N, old.N, newest.N)
		}
	})
}

func holdWithDB(t *testing.T, path string, l *bolttable.Lock) {
	t.Helper()
	o := storeOptions()
	o.Lock = l
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, storeSchema(t), o) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeDB(t, db) })
}

func TestLockCallsLogOnTheLocksLogger(t *testing.T) {
	for _, c := range []struct {
		name    string
		engines int
		run     func(t *testing.T, l *bolttable.Lock) error
	}{
		{"TakeCopy", 2, func(t *testing.T, l *bolttable.Lock) error {
			_, err := l.TakeCopy(t.Context(), gen)
			return err
		}},
		{"the layout rewrite", 1, func(_ *testing.T, l *bolttable.Lock) error { return seam.RewriteLayout(l, 0) }},
	} {
		t.Run(c.name+"'s engine opens", func(t *testing.T) {
			path := newStore(t)
			stray, def := newRecorder()
			setDefaultLogger(t, def)
			rec, logger := newRecorder()
			l := holdLock(t, path, logger)
			opts := recordEngineOptions(t)
			if err := c.run(t, l); err != nil {
				t.Fatal(err)
			}
			if len(*opts) != c.engines {
				t.Fatalf("%d engine opens, want %d", len(*opts), c.engines)
			}
			for _, o := range *opts {
				if f, err := o.OpenFile(path, os.O_RDWR, 0o600); err == nil || f != nil {
					t.Errorf("a second OpenFile call answered %v, %v; want an error and no file", f, err)
				}
			}
			reopened := 0
			for _, r := range rec.all() {
				if r.Message == "bolttable.engine.file_reopened" {
					reopened++
				}
			}
			if reopened != c.engines {
				t.Errorf("%d bolttable.engine.file_reopened records on the Lock's logger, want one per engine", reopened)
			}
			if s := stray.all(); len(s) != 0 {
				t.Errorf("records %v on slog.Default, want none", s)
			}
		})
	}
	t.Run("TakeCopy's pending file", func(t *testing.T) {
		path := newStore(t)
		stray, def := newRecorder()
		setDefaultLogger(t, def)
		rec, logger := newRecorder()
		l := holdLock(t, path, logger)
		t.Cleanup(bolttable.SetCommitPending(func(pending *os.File) error {
			_ = pending.Close()
			return syscall.EIO
		}))
		if _, err := l.TakeCopy(t.Context(), gen); !errors.Is(err, syscall.EIO) {
			t.Fatalf("TakeCopy = %v, want EIO", err)
		}
		if r := rec.all(); !slices.ContainsFunc(r, func(r slog.Record) bool { return r.Message == "filesafe: pending file close during cleanup failed" }) {
			t.Errorf("records %v on the Lock's logger, want the pending file's cleanup record", r)
		}
		if s := stray.all(); len(s) != 0 {
			t.Errorf("records %v on slog.Default, want none", s)
		}
	})
}
