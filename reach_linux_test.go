package bolttable_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	gofilesafe "github.com/cplieger/go/filesafe"
)

func init() {
	eventRows["bolttable.file.reachable"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"file", "reach"}}
}

// reachable answers the file field of each bolttable.file.reachable line
// rec holds.
func reachable(rec *recorder) []string {
	var files []string
	for _, r := range rec.all() {
		if r.Message == "bolttable.file.reachable" {
			files = append(files, attrs(r)["file"].String())
		}
	}
	return files
}

// notStored stands for a filesystem that keeps a mode of its own: the new
// file comes out readable by its group, and the mode is reported not
// stored.
func notStored(f *os.File, _ os.FileMode) (os.FileMode, error) {
	if err := f.Chmod(0o640); err != nil {
		return 0, err
	}
	return 0o640, fmt.Errorf("%w: the test's filesystem", gofilesafe.ErrModeNotStored)
}

func chmodPath(t *testing.T, path string, m os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, m); err != nil {
		t.Fatal(err)
	}
}

// TestReachIsReportedNotRefused gives each file bolttable checks a mode
// its group can read: the call succeeds and logs who else can reach it.
func TestReachIsReportedNotRefused(t *testing.T) {
	for _, c := range []struct {
		name string
		run  func(t *testing.T, l *slog.Logger) error
		file string
	}{
		{"the data file at a writable open", func(t *testing.T, l *slog.Logger) error {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), o)
			if err == nil {
				closeDB(t, db)
			}
			return err
		}, "data"},
		{"the data file at OpenReadOnly", func(t *testing.T, l *slog.Logger) error {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{Logger: l})
			if err == nil {
				err = db.Close(closeContext(t))
			}
			return err
		}, "data"},
		{"the live file a copy reads", func(t *testing.T, l *slog.Logger) error {
			path := newStore(t)
			chmodPath(t, path, 0o640)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			_, err := holdLock(t, path).TakeCopy(t.Context(), gen)
			return err
		}, "data"},
		{"the install mark", func(t *testing.T, l *slog.Logger) error {
			path := newStore(t)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			lock := holdLock(t, path)
			if err := lock.MarkInstall([]byte("r")); err != nil {
				t.Fatal(err)
			}
			chmodPath(t, filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".bolttable", "install.mark"), 0o640)
			record, ok, err := lock.InstallMark()
			if err == nil && (!ok || string(record) != "r") {
				t.Errorf("InstallMark = %q, %v, want the mark's record", record, ok)
			}
			return err
		}, "install_mark"},
		{"a new data file whose mode the filesystem did not store", func(t *testing.T, l *slog.Logger) error {
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			o := storeOptions()
			o.Logger = l
			db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), storeSchema(t), o, nil)
			if err == nil {
				closeDB(t, db)
			}
			return err
		}, "data"},
		{"a new install mark whose mode the filesystem did not store", func(t *testing.T, l *slog.Logger) error {
			path := newStore(t)
			t.Cleanup(bolttable.SetDefaultLogger(l))
			lock := holdLock(t, path)
			t.Cleanup(bolttable.SetEnforceMode(notStored))
			return lock.MarkInstall([]byte("r"))
		}, "install_mark"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec, logger := newRecorder()
			if err := c.run(t, logger); err != nil {
				t.Fatalf("= %v, want nil: who else can reach a file is reported, never refused", err)
			}
			if got := reachable(rec); len(got) == 0 || slices.ContainsFunc(got, func(f string) bool { return f != c.file }) {
				t.Errorf("bolttable.file.reachable lines name %q, want %s", got, c.file)
			}
		})
	}
}
