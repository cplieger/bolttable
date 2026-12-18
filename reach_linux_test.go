package bolttable_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	gofilesafe "github.com/cplieger/go/filesafe"
)

func init() {
	eventRows["bolttable.file.reachable"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"file", "reach"}}
}

// reachLines answers the reach of each bolttable.file.reachable line rec
// holds, by its file, failing a line that is not a warning or names dir.
func reachLines(t *testing.T, rec *recorder, dir string) map[string][]string {
	t.Helper()
	got := map[string][]string{}
	for _, r := range rec.all() {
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

// reachOf is how a warning renders who else can reach the fixture at path.
func reachOf(t *testing.T, path string) string {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	r, err := gofilesafe.ReachOf(f)
	if err != nil || r == nil {
		t.Fatalf("ReachOf(%s) = %v, %v, want a reach", path, r, err)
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

// reachableStore is a closed store whose private directory its group can
// enter.
func reachableStore(t *testing.T) (path, private string) {
	t.Helper()
	path = newStore(t)
	private = privateOf(path)
	chmodPath(t, private, 0o770)
	return path, private
}

// TestReachIsReportedNotRefused gives each file and directory bolttable
// checks a mode its group can reach: the call succeeds and logs one
// warning for it, naming who else can reach it.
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
			return want{"data": reachOf(t, path)}, err
		}},
		{"the data file at OpenReadOnly", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{Logger: l})
			if err == nil {
				err = db.Close(closeContext(t))
			}
			return want{"data": reachOf(t, path)}, err
		}},
		{"the live file a copy reads", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			_, err := holdLock(t, path).TakeCopy(t.Context(), gen)
			return want{"data": reachOf(t, path)}, err
		}},
		{"the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path := newStore(t)
			lock := holdLock(t, path)
			if err := lock.MarkInstall([]byte("r")); err != nil {
				t.Fatal(err)
			}
			mark := filepath.Join(privateOf(path), "install.mark")
			chmodPath(t, mark, 0o640)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			record, ok, err := lock.InstallMark()
			if err == nil && (!ok || string(record) != "r") {
				t.Errorf("InstallMark = %q, %v, want the mark's record", record, ok)
			}
			return want{"install_mark": reachOf(t, mark)}, err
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
			return want{"data": reachOf(t, path)}, err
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
			lock := holdLock(t, path)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			err := lock.MarkInstall([]byte("r"))
			return want{"install_mark": reachOf(t, filepath.Join(privateOf(path), "install.mark"))}, err
		}},
		{"a listing of copies", func(t *testing.T, l *slog.Logger) (want, error) {
			path, private := reachableStore(t)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			_, err := bolttable.Copies(path)
			return want{"private_dir": reachOf(t, private)}, err
		}},
		{"a prune of copies", func(t *testing.T, l *slog.Logger) (want, error) {
			path, private := reachableStore(t)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			return want{"private_dir": reachOf(t, private)}, holdLock(t, path).PruneCopies(1)
		}},
		{"a clean-up of work/", func(t *testing.T, l *slog.Logger) (want, error) {
			path, private := reachableStore(t)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			return want{"private_dir": reachOf(t, private)}, holdLock(t, path).ClearWork()
		}},
		{"a read of the install mark", func(t *testing.T, l *slog.Logger) (want, error) {
			path, private := reachableStore(t)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			_, _, err := holdLock(t, path).InstallMark()
			return want{"private_dir": reachOf(t, private)}, err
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
			return want{file: reachOf(t, target)}, err
		}})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec, logger := newRecorder()
			w, err := c.run(t, logger)
			if err != nil {
				t.Fatalf("= %v, want nil: who else can reach a file is reported, never refused", err)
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
