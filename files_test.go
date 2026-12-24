package bolttable_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func releaseIfHeld(t *testing.T, l *bolttable.Lock) {
	t.Helper()
	if l != nil {
		t.Error("the call answered a Lock")
		if err := l.Release(); err != nil {
			t.Error(err)
		}
	}
}

func TestBigEndianHostIsRefused(t *testing.T) {
	defer bolttable.SetHostLittleEndian(false)()
	dir := t.TempDir()
	path := filepath.Join(dir, "x.db")
	for name, call := range map[string]func() error{
		"LockPath":    func() error { l, err := bolttable.LockPath(t.Context(), path); releaseIfHeld(t, l); return err },
		"TryLockPath": func() error { l, err := bolttable.TryLockPath(path); releaseIfHeld(t, l); return err },
		"Look":        func() error { _, err := bolttable.Look(t.Context(), path); return err },
		"Open": func() error {
			db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
			closeIfOpen(t, db)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := call(); !errors.Is(err, errors.ErrUnsupported) {
				t.Errorf("%s = %v, want errors.ErrUnsupported", name, err)
			}
		})
	}
	if n := names(t, dir); len(n) != 0 {
		t.Errorf("the refused calls left %v", n)
	}
}
