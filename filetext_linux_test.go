package bolttable_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// TestOpenSaysWhatIsWrong reads the errors as the person who has to repair
// the file does: each names the file and what is wrong with it.
func TestOpenSaysWhatIsWrong(t *testing.T) {
	dir := t.TempDir()
	at := func(name string) string { return filepath.Join(dir, name) }
	if err := errors.Join(os.Mkdir(at("folder.db"), 0o700), os.WriteFile(at("text.db"), []byte("hello"), 0o600), os.Symlink("text.db", at("link.db")),
		os.MkdirAll(at(".lost.db.bolttable/copies"), 0o700), os.WriteFile(at(".lost.db.bolttable/copies/old-3"), nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	open := openStore(t, at("open.db"))
	defer closeDB(t, open)
	for _, c := range []struct {
		name string
		want []string
		is   error
	}{
		{"none/a.db", []string{at("none/a.db.lock"), "no such file"}, fs.ErrNotExist},
		{"folder.db", []string{"data path refused", "not a regular file"}, bolttable.ErrFileRefused},
		{"text.db", []string{"not a valid store file"}, bolttable.ErrInvalidFile},
		{"link.db", []string{"a symbolic link"}, bolttable.ErrFileRefused},
		{"lost.db", []string{"it is gone and its copies are in " + at(".lost.db.bolttable/copies")}, fs.ErrNotExist},
		{"open.db", []string{"locked"}, bolttable.ErrLocked},
	} {
		_, err := bolttable.Open(context.Background(), at(c.name), storeSchema(t), storeOptions())
		if !errors.Is(err, c.is) {
			t.Errorf("%s: %v, want %v", c.name, err, c.is)
			continue
		}
		for _, w := range append(c.want, at(c.name)) {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("%s: %q does not say %q", c.name, err, w)
			}
		}
	}
}

// eachInTree calls fn on err and on every error errors.As reaches below it.
func eachInTree(err error, fn func(error)) {
	if err == nil {
		return
	}
	fn(err)
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		eachInTree(u.Unwrap(), fn)
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			eachInTree(e, fn)
		}
	}
}

// failEngineOpen makes the engine's open take its file, close it and
// answer what returns; what may panic.
func failEngineOpen(t *testing.T, what func(path string) error) {
	t.Helper()
	t.Cleanup(bolttable.SetEngineOpen(func(path string, mode os.FileMode, o *bbolt.Options) (*bbolt.DB, error) {
		f, err := o.OpenFile(path, os.O_RDWR, mode)
		if err != nil {
			return nil, err
		}
		_ = f.Close()
		return nil, what(path)
	}))
}

// privateOf answers the private directory of a data path.
func privateOf(path string) string {
	return filepath.Join(filepath.Dir(path), bolttable.PrivateDirName(filepath.Base(path)))
}
