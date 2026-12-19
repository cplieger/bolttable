package bolttable_test

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	gofilesafe "github.com/cplieger/go/filesafe"
)

func reachLines(t *testing.T, rec *recorder, dir string) map[string][]string {
	t.Helper()
	got := map[string][]string{}
	for _, r := range rec.all() {
		if strings.HasPrefix(r.Message, "filesafe: private") {
			t.Errorf("a second warning, filesafe's: %s", r.Message)
		}
		if r.Message != "bolttable.file.reachable" {
			continue
		}
		if r.Level != slog.LevelWarn {
			t.Errorf("level %v, want WARN", r.Level)
		}
		a := attrs(r)
		for k, v := range a {
			if strings.Contains(v.String(), dir) {
				t.Errorf("field %s = %q names the fixture's path", k, v.String())
			}
		}
		got[a["file"].String()] = append(got[a["file"].String()], a["reach"].String())
	}
	return got
}

// reachOf is how a warning renders who else can reach the fixture at
// path, or why it cannot be read, so the call's own error is the one
// reported.
func reachOf(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return err.Error()
	}
	defer func() { _ = f.Close() }()
	r, err := gofilesafe.ReachOf(f)
	if err != nil || r == nil {
		return fmt.Sprintf("ReachOf = %v, %v", r, err)
	}
	return r.String()
}

var unproven = (&gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}).String()

// notStored stands for a filesystem that keeps a mode of its own: the new
// file comes out readable by its group, and the mode is reported not
// stored.
func notStored(f *os.File, _ os.FileMode) (os.FileMode, error) {
	if err := f.Chmod(0o640); err != nil {
		return 0, err
	}
	return 0o640, fmt.Errorf("%w: the test's filesystem", gofilesafe.ErrModeNotStored)
}

// chmodRefused stands for a filesystem that refuses the chmod.
func chmodRefused(*os.File, os.FileMode) (os.FileMode, error) { return 0, syscall.EPERM }

func chmodPath(t *testing.T, path string, m os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, m); err != nil {
		t.Fatal(err)
	}
}

// reachableStore is a closed store whose private directory, work/ and
// copies/ its group can enter, and the reach of each by its file.
func reachableStore(t *testing.T) (path string, reach map[string]string) {
	t.Helper()
	path = newStore(t)
	private := privateOf(path)
	reach = map[string]string{}
	for file, dir := range map[string]string{"private_dir": private, "work": filepath.Join(private, "work"), "copies": filepath.Join(private, "copies")} {
		chmodPath(t, dir, 0o770)
		reach[file] = reachOf(dir)
	}
	return path, reach
}

// reachableCopies is a closed store whose copies/ its group can enter,
// and that folder's reach.
func reachableCopies(t *testing.T) (path, reach string) {
	t.Helper()
	path = newStore(t)
	copies := filepath.Join(privateOf(path), "copies")
	chmodPath(t, copies, 0o770)
	return path, reachOf(copies)
}

// only keeps the files of reach a call opens.
func only(reach map[string]string, files ...string) map[string]string {
	out := map[string]string{}
	for _, f := range files {
		out[f] = reach[f]
	}
	return out
}

func TestReachIsReportedNotRefused(t *testing.T) {
	type want map[string]string
	cases := []struct {
		name string
		run  func(t *testing.T, l *slog.Logger) (want, error)
	}{
		{"the data file at a writable open", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
			if err == nil {
				closeDB(t, db)
			}
			return want{"data": reachOf(path)}, err
		}},
		{"the data file at OpenReadOnly", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{Logger: l})
			if err == nil {
				err = db.Close(closeContext(t))
			}
			return want{"data": reachOf(path)}, err
		}},
		{"the live file a copy reads", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			_, err := holdLock(t, path, l).TakeCopy(t.Context(), gen)
			return want{"data": reachOf(path)}, err
		}},
		{"the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			lock := holdLock(t, path, l)
			if err := lock.MarkInstall([]byte("r")); err != nil {
				t.Fatal(err)
			}
			mark := filepath.Join(privateOf(path), "install.mark")
			chmodPath(t, mark, 0o640)
			record, ok, err := lock.InstallMark()
			if err == nil && (!ok || string(record) != "r") {
				t.Errorf("InstallMark = %q, %v, want the mark's record", record, ok)
			}
			return want{"install_mark": reachOf(mark)}, err
		}},
		{"a new data file whose mode the filesystem did not store", func(t *testing.T, l *slog.Logger) (want, error) {
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			path := filepath.Join(t.TempDir(), "x.db")
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), path, storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			return want{"data": reachOf(path)}, err
		}},
		{"a new data file whose chmod the filesystem refused", func(t *testing.T, l *slog.Logger) (want, error) {
			t.Cleanup(bolttable.SetEnforceMode(chmodRefused))
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			return want{"data": unproven}, err
		}},
		{"a new install mark whose mode the filesystem did not store", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			lock := holdLock(t, path, l)
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			err := lock.MarkInstall([]byte("r"))
			return want{"install_mark": reachOf(filepath.Join(privateOf(path), "install.mark"))}, err
		}},
		{"a listing of copies", func(t *testing.T, l *slog.Logger) (want, error) {
			path, copies := reachableCopies(t)
			_, err := bolttable.Copies(path, l)
			return want{"copies": copies}, err
		}},
		{"a listing of copies whose private directory is reachable too", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			_, err := bolttable.Copies(path, l)
			return only(reach, "private_dir", "copies"), err
		}},
		{"two listings of copies with no logger, each on the default of its call", func(t *testing.T, l *slog.Logger) (want, error) {
			path, copies := reachableCopies(t)
			first, firstLogger := newRecorder()
			setDefaultLogger(t, firstLogger)
			if _, err := bolttable.Copies(path, nil); err != nil {
				t.Fatal(err)
			}
			if got := reachLines(t, first, filepath.Dir(t.TempDir())); len(got) != 1 || len(got["copies"]) != 1 {
				t.Errorf("the first listing's lines %v on its default, want one about copies", got)
			}
			setDefaultLogger(t, l)
			_, err := bolttable.Copies(path, nil)
			return want{"copies": copies}, err
		}},
		{"a fresh work name", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, privateOf(path), 0o770)
			_, err := holdLock(t, path, l).WorkFile("new")
			return want{"private_dir": reachOf(privateOf(path))}, err
		}},
		{"a read of the install mark through a Lock from LockPath", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock, err := bolttable.LockPath(t.Context(), path, l)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lock.Release() })
			_, _, err = lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a read of the install mark through a Lock from TryLockPath with no logger", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			stray := setDefaultLogger(t, l)
			lock := holdLock(t, path, nil)
			slog.SetDefault(stray)
			_, _, err := lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a read of the install mark through a Lock from LockPath with no logger", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			stray := setDefaultLogger(t, l)
			lock, err := bolttable.LockPath(t.Context(), path, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lock.Release() })
			slog.SetDefault(stray)
			_, _, err = lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a prune of copies", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir", "copies"), lock.PruneCopies(1)
		}},
		{"a clean-up of work/", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir", "work", "copies"), lock.ClearWork()
		}},
		{"a read of the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			_, _, err := lock.InstallMark()
			return only(reach, "private_dir"), err
		}},
		{"a clear of the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir"), lock.ClearInstall()
		}},
		{"the layout rewrite", func(t *testing.T, l *slog.Logger) (want, error) {
			path, reach := reachableStore(t)
			lock := holdLock(t, path, l)
			return only(reach, "private_dir"), seam.RewriteLayout(lock, 0)
		}},
	}
	for _, sub := range []string{"", "work", "copies"} {
		cases = append(cases, struct {
			name string
			run  func(t *testing.T, l *slog.Logger) (want, error)
		}{"a found private directory ." + sub + " its group can enter, at Create", func(t *testing.T, l *slog.Logger) (want, error) {
			dir := t.TempDir()
			target := filepath.Join(dir, ".x.db.bolttable", sub)
			if err := os.MkdirAll(target, 0o700); err != nil {
				t.Fatal(err)
			}
			chmodPath(t, target, 0o770)
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), filepath.Join(dir, "x.db"), storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			if m := mode(t, target); m != os.ModeDir|0o770 {
				t.Errorf("mode %v, want the found 0770 kept", m)
			}
			file := sub
			if file == "" {
				file = "private_dir"
			}
			return want{file: reachOf(target)}, err
		}})
	}
	cases = append(cases, struct {
		name string
		run  func(t *testing.T, l *slog.Logger) (want, error)
	}{"a private directory whose mode the filesystem did not store, at Create", func(t *testing.T, l *slog.Logger) (want, error) {
		t.Cleanup(bolttable.SetEnsurePrivateDir(func(root *os.Root, name string, opts ...gofilesafe.PrivateDirOption) (gofilesafe.PrivateDirResult, error) {
			res, err := gofilesafe.EnsurePrivateDirInRoot(root, name, opts...)
			if err == nil && name == "work" {
				res.Reach = &gofilesafe.Reach{Kind: gofilesafe.ReachUnproven}
			}
			return res, err
		}))
		o := storeOptions()
		o.Logger = l
		db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), o, nil)
		if err == nil {
			closeDB(t, db)
		}
		return want{"work": unproven}, err
	}})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			strayRec, stray := newRecorder()
			setDefaultLogger(t, stray)
			rec, logger := newRecorder()
			w, err := c.run(t, logger)
			if err != nil {
				t.Fatalf("= %v, want nil: who else can reach a file is reported, never refused", err)
			}
			if s := reachLines(t, strayRec, filepath.Dir(t.TempDir())); len(s) != 0 {
				t.Errorf("bolttable.file.reachable lines %v on slog.Default, want each on the call's logger", s)
			}
			got := reachLines(t, rec, filepath.Dir(t.TempDir()))
			if len(got) != len(w) {
				t.Errorf("bolttable.file.reachable lines %v, want one for each of %v", got, w)
			}
			for file, reach := range w {
				if g := got[file]; len(g) != 1 || g[0] != reach {
					t.Errorf("file %s: reach %q, want exactly one %q", file, g, reach)
				}
			}
		})
	}
}

// TestNewFileModeFailureOtherThanEPERMRefuses keeps a mode request's other
// failures refusals: only a mode not stored and chmod's EPERM are reported.
func TestNewFileModeFailureOtherThanEPERMRefuses(t *testing.T) {
	t.Cleanup(bolttable.SetEnforceMode(func(*os.File, os.FileMode) (os.FileMode, error) { return 0, syscall.EACCES }))
	_, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), storeOptions(), nil)
	if !errors.Is(err, syscall.EACCES) {
		t.Errorf("Create = %v, want it refused with EACCES", err)
	}
}
