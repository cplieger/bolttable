package bolttable_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	typedErrors = append(typedErrors,
		typedRow{
			name:  "FileError",
			err:   &bolttable.FileError{Check: bolttable.FileLock, Err: fs.ErrPermission},
			match: bolttable.ErrFileRefused, class: unwritable, outcome: writeFault,
			parts: []string{string(bolttable.FileLock), fs.ErrPermission.Error()},
		},
		typedRow{
			name:  "FileError without a cause",
			err:   &bolttable.FileError{Check: bolttable.FileInstall},
			match: bolttable.ErrFileRefused, class: unwritable, outcome: writeFault,
			parts: []string{string(bolttable.FileInstall)},
		},
	)
	entryPoints = append(entryPoints,
		entryPoint{"LockPath", func(t *testing.T, path string) error {
			l, err := bolttable.LockPath(t.Context(), path, nil)
			releaseIfHeld(t, l)
			return err
		}},
		entryPoint{"TryLockPath", func(t *testing.T, path string) error {
			l, err := bolttable.TryLockPath(path, nil)
			releaseIfHeld(t, l)
			return err
		}},
	)
}

// entryPoint is one call that opens or locks a store path; the platform
// and byte-order refusals run over every one. A unit that adds an entry
// point appends it from its own test file's init function.
type entryPoint struct {
	name string
	call func(t *testing.T, path string) error
}

var entryPoints []entryPoint

func releaseIfHeld(t *testing.T, l *bolttable.Lock) {
	t.Helper()
	if l != nil {
		t.Error("the call answered a Lock")
		if err := returns(t, "the Lock's release", l.Release); err != nil {
			t.Error(err)
		}
	}
}

// refusedTouchingNothing runs every entry point on a path in an empty
// directory and requires an error matching want and an empty directory.
func refusedTouchingNothing(t *testing.T, want error) {
	t.Helper()
	if len(entryPoints) == 0 {
		t.Fatal("no entry points")
	}
	for _, e := range entryPoints {
		t.Run(e.name, func(t *testing.T) {
			dir := t.TempDir()
			err := e.call(t, filepath.Join(dir, "x.db"))
			if !errors.Is(err, want) {
				t.Errorf("err = %v, want %v", err, want)
			}
			entries, rerr := os.ReadDir(dir)
			if rerr != nil {
				t.Fatal(rerr)
			}
			for _, de := range entries {
				t.Errorf("%s created %s", e.name, de.Name())
			}
		})
	}
}

func TestOpenRefusesBigEndian(t *testing.T) {
	restore := bolttable.SetHostLittleEndian(false)
	defer restore()
	refusedTouchingNothing(t, errors.ErrUnsupported)
}

func TestSyncDirRefusesUnconfirmedSync(t *testing.T) {
	var cause error = syscall.EIO
	for _, c := range []struct {
		name    string
		durable bool
		err     error
		want    error
	}{
		{"durable", true, nil, nil},
		{"not durable with no error", false, nil, bolttable.ErrFileRefused},
		{"an error", false, cause, cause},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := bolttable.SyncAnswer(".x.db.bolttable/work", c.durable, c.err)
			if c.want == nil {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			var fe *bolttable.FileError
			if !errors.As(err, &fe) || fe.Check != bolttable.FileSync || fe.Path() != ".x.db.bolttable/work" || !errors.Is(err, c.want) {
				t.Errorf("err = %v, want a FileSync *FileError for .x.db.bolttable/work matching %v", err, c.want)
			}
		})
	}
}
