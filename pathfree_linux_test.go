package bolttable_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

// tenantDir is the name of the directory every refusal below runs under:
// shaped like a deployment's secret, so no error may carry it.
const tenantDir = "s3cr3t-tenant"

// refusal is one refusal a caller can meet, driven on a store at
// <tmp>/s3cr3t-tenant/app.db.
type refusal struct {
	name  string
	check bolttable.FileCheck
	path  string // the *FileError's Path(): relative to the data file's directory, "" for the data file
	drive func(t *testing.T, path string) error
}

// tenantStore answers a fresh data path under a directory named tenantDir.
func tenantStore(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), tenantDir)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "app.db")
}

// createAt creates a store at path and closes it.
func createAt(t *testing.T, path string) {
	t.Helper()
	db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
}

func openTenant(t *testing.T, path string) error {
	t.Helper()
	db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	closeIfOpen(t, db)
	return err
}

func createTenant(t *testing.T, path string) error {
	t.Helper()
	db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
	closeIfOpen(t, db)
	return err
}

func readTenant(t *testing.T, path string) error {
	t.Helper()
	r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
	if r != nil {
		_ = r.Close(closeContext(t))
	}
	return err
}

// underLock runs fn under a Lock of path and releases it.
func underLock(t *testing.T, path string, fn func(l *bolttable.Lock) error) error {
	t.Helper()
	l, err := bolttable.TryLockPath(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := l.Release(); err != nil {
			t.Error(err)
		}
	}()
	return fn(l)
}

// privateOf answers the private directory of a data path.
func privateOf(path string) string {
	return filepath.Join(filepath.Dir(path), bolttable.PrivateDirName(filepath.Base(path)))
}

func plantSymlink(t *testing.T, at string) {
	t.Helper()
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, at); err != nil {
		t.Fatal(err)
	}
}

func chmod(t *testing.T, path string, m os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, m); err != nil {
		t.Fatal(err)
	}
}

var private = bolttable.PrivateDirName("app.db")

// refusals is every refusal of the module's file handling.
var refusals = []refusal{
	{"Open of a missing data file", bolttable.FileData, "", func(t *testing.T, path string) error {
		return openTenant(t, path)
	}},
	{"OpenReadOnly of a missing data file", bolttable.FileData, "", func(t *testing.T, path string) error {
		return readTenant(t, path)
	}},
	{"OpenReadOnly in a missing directory", bolttable.FileData, "", func(t *testing.T, path string) error {
		return readTenant(t, filepath.Join(filepath.Dir(path), "missing", "app.db"))
	}},
	{"Create over a data file", bolttable.FileData, "", func(t *testing.T, path string) error {
		createAt(t, path)
		return createTenant(t, path)
	}},
	{"Open of a symlinked data file", bolttable.FileData, "", func(t *testing.T, path string) error {
		plantSymlink(t, path)
		return openTenant(t, path)
	}},
	{"Open of a data file open to others", bolttable.FileData, "", func(t *testing.T, path string) error {
		createAt(t, path)
		chmod(t, path, 0o644)
		return openTenant(t, path)
	}},
	{"OpenReadOnly of a fifo", bolttable.FileData, "", func(t *testing.T, path string) error {
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Fatal(err)
		}
		return readTenant(t, path)
	}},
	{"TryLockPath of a symlinked lock file", bolttable.FileLock, "app.db.lock", func(t *testing.T, path string) error {
		plantSymlink(t, path+".lock")
		l, err := bolttable.TryLockPath(path)
		releaseIfHeld(t, l)
		return err
	}},
	{"LockPath in a missing directory", bolttable.FileLock, "app.db.lock", func(t *testing.T, path string) error {
		l, err := bolttable.LockPath(t.Context(), filepath.Join(filepath.Dir(path), "missing", "app.db"))
		releaseIfHeld(t, l)
		return err
	}},
	{"Open beside a private directory open to others", bolttable.FilePrivateDir, private, func(t *testing.T, path string) error {
		createAt(t, path)
		chmod(t, privateOf(path), 0o755)
		return openTenant(t, path)
	}},
	{"Open beside a work entry that is a file", bolttable.FilePrivateDir, private + "/work", func(t *testing.T, path string) error {
		createAt(t, path)
		work := filepath.Join(privateOf(path), "work")
		if err := os.Remove(work); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(work, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return openTenant(t, path)
	}},
	{"Create beside a symlinked copies directory", bolttable.FilePrivateDir, private + "/copies", func(t *testing.T, path string) error {
		if err := os.Mkdir(privateOf(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), filepath.Join(privateOf(path), "copies")); err != nil {
			t.Fatal(err)
		}
		return createTenant(t, path)
	}},
	{"Copies beside a copies directory open to others", bolttable.FilePrivateDir, private + "/copies", func(t *testing.T, path string) error {
		createAt(t, path)
		chmod(t, filepath.Join(privateOf(path), "copies"), 0o755)
		_, err := bolttable.Copies(path)
		return err
	}},
	{"Open beside a standing install mark", bolttable.FileInstall, private + "/install.mark", func(t *testing.T, path string) error {
		createAt(t, path)
		if err := underLock(t, path, func(l *bolttable.Lock) error { return l.MarkInstall([]byte("r")) }); err != nil {
			t.Fatal(err)
		}
		return openTenant(t, path)
	}},
	{"InstallMark of a symlinked mark", bolttable.FileInstall, private + "/install.mark", func(t *testing.T, path string) error {
		createAt(t, path)
		plantSymlink(t, filepath.Join(privateOf(path), "install.mark"))
		return underLock(t, path, func(l *bolttable.Lock) error {
			_, _, err := l.InstallMark()
			return err
		})
	}},
	{"Install of a name work/ does not hold", bolttable.FileReplace, private + "/work/copy-0123456789abcdef", func(t *testing.T, path string) error {
		createAt(t, path)
		return underLock(t, path, func(l *bolttable.Lock) error { return l.Install("copy-0123456789abcdef") })
	}},
	{"Open whose parent sync fails", bolttable.FileSync, "", func(t *testing.T, path string) error {
		createAt(t, path)
		dir := filepath.Dir(path)
		t.Cleanup(bolttable.SetSyncDir(func(d string) error {
			if d == dir {
				return syscall.EIO
			}
			return nil
		}))
		return openTenant(t, path)
	}},
	{"MarkInstall whose work/ sync fails", bolttable.FileSync, private + "/work", func(t *testing.T, path string) error {
		work := filepath.Join(privateOf(path), "work")
		t.Cleanup(bolttable.SetSyncDir(func(d string) error {
			if d == work {
				return syscall.EIO
			}
			return nil
		}))
		if err := os.MkdirAll(work, 0o700); err != nil {
			t.Fatal(err)
		}
		return underLock(t, path, func(l *bolttable.Lock) error { return l.MarkInstall([]byte("r")) })
	}},
	{"Open whose clean-up fails", bolttable.FileCleanup, private + "/work/left", func(t *testing.T, path string) error {
		createAt(t, path)
		if err := os.WriteFile(filepath.Join(privateOf(path), "work", "left"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(bolttable.SetRemoveWorkEntry(func(string) error { return &os.PathError{Op: "unlinkat", Path: path, Err: syscall.EBUSY} }))
		return openTenant(t, path)
	}},
}

// TestRefusalsNamePathsRelativeToTheDataFile drives every refusal under a
// directory named like a secret: no rendering of the error, nor of any
// error errors.As reaches below it, carries the caller's directory, and
// the *FileError names only a file bolttable derived, relative to the
// data file's directory.
func TestRefusalsNamePathsRelativeToTheDataFile(t *testing.T) {
	for _, r := range refusals {
		t.Run(r.name, func(t *testing.T) {
			path := tenantStore(t)
			err := r.drive(t, path)
			fe, ok := errors.AsType[*bolttable.FileError](err)
			if !ok {
				t.Fatalf("err = %v, want a *FileError", err)
			}
			if fe.Check != r.check || fe.Path() != r.path {
				t.Errorf("FileError{%q, %q}, want {%q, %q}", fe.Check, fe.Path(), r.check, r.path)
			}
			eachInTree(err, func(e error) { assertRendersNoTenant(t, e) })
		})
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

// assertRendersNoTenant fails when Error, json.Marshal or any fmt verb of
// err, of a copy of it or of a copy in an unexported field holds
// tenantDir: each can walk the struct, the last without calling Format.
func assertRendersNoTenant(t *testing.T, err error) {
	t.Helper()
	free := func(what, s string) {
		t.Helper()
		if strings.Contains(s, tenantDir) {
			t.Errorf("%s of %T = %q, want it free of %q", what, err, s, tenantDir)
		}
	}
	free("Error()", err.Error())
	if b, mErr := json.Marshal(err); mErr == nil {
		free("json.Marshal", string(b))
	}
	var cp any = err
	if v := reflect.ValueOf(err); v.Kind() == reflect.Pointer && !v.IsNil() {
		cp = v.Elem().Interface()
	}
	nested := struct{ held any }{cp}
	for _, verb := range []string{"%s", "%q", "%v", "%+v", "%#v"} {
		free(verb, fmt.Sprintf(verb, err))
		free(verb+" of a copy", fmt.Sprintf(verb, cp))
		free(verb+" of a nested copy", fmt.Sprintf(verb, nested))
	}
}

// failure is one error a caller can meet that names no file of its own:
// a check of the data file's pages or the engine's open, driven on a store
// at <tmp>/s3cr3t-tenant/app.db.
type failure struct {
	name  string
	want  error
	drive func(t *testing.T, path string) error
}

// failingReader serves r and fails every read at or past from as reading
// the file at path fails.
type failingReader struct {
	r    io.ReaderAt
	from int64
	path string
}

func (f failingReader) ReadAt(b []byte, off int64) (int, error) {
	if off >= f.from {
		return 0, &fs.PathError{Op: "read", Path: f.path, Err: syscall.EIO}
	}
	return f.r.ReadAt(b, off)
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

// engineFailures is every failure of the data file's checks and the engine's
// open, each with the error it matches.
var engineFailures = []failure{
	{"Open of a file whose meta pages are not the engine's", bolttable.ErrInvalidFile, func(t *testing.T, path string) error {
		createAt(t, path)
		if err := os.WriteFile(path, make([]byte, 2*craftPageSize), 0o600); err != nil {
			t.Fatal(err)
		}
		return openTenant(t, path)
	}},
	{"a page read that fails", syscall.EIO, func(t *testing.T, path string) error {
		b := validPages().bytes()
		_, err := bolttable.CheckPages(failingReader{bytes.NewReader(b), 2 * craftPageSize, path}, int64(len(b)))
		if !errors.Is(err, bolttable.ErrInvalidFile) {
			t.Errorf("err = %v, want ErrInvalidFile", err)
		}
		return err
	}},
	{"Open whose engine rejects the meta", bolttable.ErrInvalidFile, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(string) error { return bolterrors.ErrInvalid })
		return openTenant(t, path)
	}},
	{"OpenReadOnly whose engine panics reading the file", bolttable.ErrInvalidFile, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(string) error { panic("a fault reading the file") })
		return readTenant(t, path)
	}},
	{"Open whose engine fails to stat the file", syscall.EIO, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(p string) error {
			return fmt.Errorf("file stat error: %w", &fs.PathError{Op: "stat", Path: p, Err: syscall.EIO})
		})
		return openTenant(t, path)
	}},
}

// TestFailuresNameNoPath drives every failure of the data file's checks
// and the engine's open under a directory named like a secret: each
// matches its error, and no rendering of it, nor of any error errors.As
// reaches below it, carries the caller's directory.
func TestFailuresNameNoPath(t *testing.T) {
	for _, f := range engineFailures {
		t.Run(f.name, func(t *testing.T) {
			err := f.drive(t, tenantStore(t))
			if !errors.Is(err, f.want) {
				t.Fatalf("err = %v, want %v", err, f.want)
			}
			eachInTree(err, func(e error) { assertRendersNoTenant(t, e) })
		})
	}
}
