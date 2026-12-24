package bolttable_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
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
			err:   &bolttable.FileError{Check: bolttable.FileSync},
			match: bolttable.ErrFileRefused, class: unwritable, outcome: writeFault,
			parts: []string{string(bolttable.FileSync)},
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

// entryPoint is one call that opens or locks a store path; the byte-order
// refusal runs over every one. A unit that adds an entry point appends it
// from its own test file's init function.
type entryPoint struct {
	name string
	call func(t *testing.T, path string) error
}

var entryPoints []entryPoint

func releaseIfHeld(t *testing.T, l *bolttable.Lock) {
	t.Helper()
	if l != nil {
		t.Error("the call answered a Lock")
		if err := l.Release(); err != nil {
			t.Error(err)
		}
	}
}

func TestOpenRefusesBigEndian(t *testing.T) {
	restore := bolttable.SetHostLittleEndian(false)
	defer restore()
	if len(entryPoints) == 0 {
		t.Fatal("no entry points")
	}
	for _, e := range entryPoints {
		t.Run(e.name, func(t *testing.T) {
			dir := t.TempDir()
			err := e.call(t, filepath.Join(dir, "x.db"))
			if !errors.Is(err, errors.ErrUnsupported) {
				t.Errorf("err = %v, want errors.ErrUnsupported", err)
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
