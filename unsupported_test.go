//go:build !(linux || darwin || dragonfly || freebsd || netbsd || openbsd)

package bolttable

import (
	"errors"
	"flag"
	"os"
	"testing"
)

// TestMain runs only TestUnsupportedPlatform on a platform with no file
// lock. There every entry point refuses with errors.ErrUnsupported, as the
// README states, so the rest of the suite has nothing to exercise.
func TestMain(m *testing.M) {
	if err := flag.Set("test.run", "^TestUnsupportedPlatform$"); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

func TestUnsupportedPlatform(t *testing.T) {
	path := tempPath(t)
	s := NewSchema("test")
	if _, err := s.Namespace("a"); err != nil {
		t.Fatalf("Namespace: %v", err)
	}
	if db, err := Open(path, s, Options{}); !errors.Is(err, errors.ErrUnsupported) {
		if db != nil {
			_ = db.Close()
		}
		t.Errorf("Open = %v, want an error wrapping errors.ErrUnsupported", err)
	}
	if rdb, err := OpenReadOnly(path, s, ReadOptions{}); !errors.Is(err, errors.ErrUnsupported) {
		if rdb != nil {
			_ = rdb.Close()
		}
		t.Errorf("OpenReadOnly = %v, want an error wrapping errors.ErrUnsupported", err)
	}
	if l, err := LockPath(path, 0); !errors.Is(err, errors.ErrUnsupported) {
		if l != nil {
			_ = l.Release()
		}
		t.Errorf("LockPath = %v, want an error wrapping errors.ErrUnsupported", err)
	}
	if l, err := NewLive(path, s, Options{}); !errors.Is(err, errors.ErrUnsupported) {
		if l != nil {
			_ = l.Close()
		}
		t.Errorf("NewLive = %v, want an error wrapping errors.ErrUnsupported", err)
	}
}
