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
	gofilesafe "github.com/cplieger/go/filesafe"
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
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
		return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
}

func openTenant(t *testing.T, path string) error {
	t.Helper()
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
		return bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
	})
	closeIfOpen(t, db)
	return err
}

func createTenant(t *testing.T, path string) error {
	t.Helper()
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
		return bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
	})
	closeIfOpen(t, db)
	return err
}

func readTenant(t *testing.T, path string) error {
	t.Helper()
	r, err := returns2(t, "OpenReadOnly", func() (*bolttable.ReadDB, error) {
		return bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
	})
	if r != nil {
		_ = returns(t, "the store's Close", func() error { return r.Close(closeContext(t)) })
	}
	return err
}

// underLock runs fn under a Lock of path and releases it.
func underLock(t *testing.T, path string, fn func(l *bolttable.Lock) error) error {
	t.Helper()
	l, err := returns2(t, "TryLockPath", func() (*bolttable.Lock, error) { return bolttable.TryLockPath(path, nil) })
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := returns(t, "the Lock's release", l.Release); err != nil {
			t.Error(err)
		}
	}()
	return returns(t, "the call under the Lock", func() error { return fn(l) })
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
	{"OpenReadOnly of a fifo", bolttable.FileData, "", func(t *testing.T, path string) error {
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Fatal(err)
		}
		return readTenant(t, path)
	}},
	{"TryLockPath of a symlinked lock file", bolttable.FileLock, "app.db.lock", func(t *testing.T, path string) error {
		plantSymlink(t, path+".lock")
		l, err := bolttable.TryLockPath(path, nil)
		releaseIfHeld(t, l)
		return err
	}},
	{"LockPath in a missing directory", bolttable.FileLock, "app.db.lock", func(t *testing.T, path string) error {
		l, err := bolttable.LockPath(t.Context(), filepath.Join(filepath.Dir(path), "missing", "app.db"), nil)
		releaseIfHeld(t, l)
		return err
	}},
	{"Open beside a private directory that is a symlink", bolttable.FilePrivateDir, private, func(t *testing.T, path string) error {
		createAt(t, path)
		if err := os.RemoveAll(privateOf(path)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), privateOf(path)); err != nil {
			t.Fatal(err)
		}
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
	{"Copies beside a copies entry that is a file", bolttable.FilePrivateDir, private + "/copies", func(t *testing.T, path string) error {
		createAt(t, path)
		copies := filepath.Join(privateOf(path), "copies")
		if err := os.Remove(copies); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(copies, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := bolttable.Copies(path, nil)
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
	{"PruneCopies of a copy that is a directory", bolttable.FilePrivateDir, private + "/copies/old-1", func(t *testing.T, path string) error {
		createAt(t, path)
		copies := filepath.Join(privateOf(path), "copies")
		if err := os.MkdirAll(filepath.Join(copies, "old-1", "held"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(copies, "old-2"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return underLock(t, path, func(l *bolttable.Lock) error { return l.PruneCopies(1) })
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

// TestPathFreeTakesFilesafeNamesOut hands the reduction filesafe's own
// errors, which answer an absolute name through Name and wrap the
// system's path errors, and checks that no name is left while each still
// matches its sentinel.
func TestPathFreeTakesFilesafeNamesOut(t *testing.T) {
	dir := filepath.Join(t.TempDir(), tenantDir)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing")
	notDir := filepath.Join(dir, "file")
	if err := os.WriteFile(notDir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	reachErr := func(_ *gofilesafe.Reach, err error) error { return err }
	_, writeErr := gofilesafe.WriteFile(t.Context(), filepath.Join(missing, "f"), []byte("x"))
	for _, c := range []struct {
		name string
		err  error
		want error
	}{
		{"a data directory that is a file", reachErr(gofilesafe.CheckDataDir(notDir)), gofilesafe.ErrNotDirectory},
		{"a missing data directory", reachErr(gofilesafe.CheckDataDir(missing)), fs.ErrNotExist},
		{"a write into a missing directory", writeErr, fs.ErrNotExist},
	} {
		t.Run(c.name, func(t *testing.T) {
			named := false
			eachInTree(c.err, func(e error) {
				n, ok := e.(interface{ Name() string })
				named = named || strings.Contains(e.Error(), tenantDir) || ok && strings.Contains(n.Name(), tenantDir)
			})
			if !named {
				t.Fatalf("filesafe's error %v names no %s, so the case proves nothing", c.err, tenantDir)
			}
			got := bolttable.PathFree(fmt.Errorf("bolttable: %w", c.err))
			if !errors.Is(got, c.want) {
				t.Errorf("PathFree(%v) = %v, want it to match %v", c.err, got, c.want)
			}
			eachInTree(got, func(e error) { assertRendersNoTenant(t, e) })
		})
	}
}

// TestPathFreeKeepsAShortRead reads past the end of a file, as a page
// check of a cut file does, and requires the end of file itself.
func TestPathFreeKeepsAShortRead(t *testing.T) {
	dir := filepath.Join(t.TempDir(), tenantDir)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(filepath.Join(dir, "short"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	_, err = f.ReadAt(make([]byte, 8), 0)
	if got := bolttable.PathFree(err); got != io.EOF {
		t.Errorf("PathFree(%v) = %v, want io.EOF itself", err, got)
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
// It also fails when err is an operating system error that carries a
// path, or answers a name through a Name method, as filesafe's errors do.
func assertRendersNoTenant(t *testing.T, err error) {
	t.Helper()
	free := func(what, s string) {
		t.Helper()
		if strings.Contains(s, tenantDir) {
			t.Errorf("%s of %T = %q, want it free of %q", what, err, s, tenantDir)
		}
	}
	free("Error()", err.Error())
	switch e := err.(type) {
	case *fs.PathError, *os.LinkError:
		t.Errorf("%T in the tree, want the errno alone: %v", e, e)
	case interface{ Name() string }:
		t.Errorf("%T in the tree answers the name %q", e, e.Name())
	}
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
// a check of the data file's pages, the engine's open, commit or close, a
// copy, or a free-space or filesystem read, driven on a store at
// <tmp>/s3cr3t-tenant/app.db.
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

// updateFailing answers an Update of a store created at path whose engine
// commit answers cause, checking that it matches ErrCommit.
func updateFailing(t *testing.T, path string, cause error) error {
	t.Helper()
	createAt(t, path)
	db := openStore(t, path)
	t.Cleanup(bolttable.SetCommitHook(func(func() error) error { return cause }))
	err := returns(t, "the Update", func() error { return db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, "x") }) })
	if !errors.Is(err, bolttable.ErrCommit) {
		t.Errorf("Update = %v, want ErrCommit", err)
	}
	return err
}

// takeCopyOf answers a TakeCopy of a store created at path.
func takeCopyOf(t *testing.T, path string) error {
	t.Helper()
	createAt(t, path)
	return underLock(t, path, func(l *bolttable.Lock) error {
		_, err := returns2(t, "TakeCopy", func() (bolttable.Copy, error) { return l.TakeCopy(t.Context(), gen) })
		return err
	})
}

// pathFreeFailures is every failure that names no file of the caller's own, each
// with the error it matches. The engine's errors are shaped as bbolt
// v1.5.1 builds them: an *fs.PathError naming the absolute file it
// opened, wrapped or formatted as text.
var pathFreeFailures = []failure{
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
		if !errors.Is(err, bolttable.ErrReadFault) {
			t.Errorf("err = %v, want ErrReadFault", err)
		}
		return err
	}},
	{"Open whose engine reads no meta", bolttable.ErrReadFault, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(string) error { return bolterrors.ErrInvalid })
		return openTenant(t, path)
	}},
	{"Open whose engine rejects the meta's checksum", bolttable.ErrInvalidFile, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(string) error { return bolterrors.ErrChecksum })
		return openTenant(t, path)
	}},
	{"OpenReadOnly whose engine panics reading the file", bolttable.ErrInvalidFile, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(string) error { panic("a fault reading the file") })
		return readTenant(t, path)
	}},
	{"OpenReadOnly whose engine meets a memory fault", bolttable.ErrReadFault, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(string) error { memoryFault(); return nil })
		return readTenant(t, path)
	}},
	{"Open whose engine fails to stat the file", syscall.EIO, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(p string) error {
			return fmt.Errorf("file stat error: %w", &fs.PathError{Op: "stat", Path: p, Err: syscall.EIO})
		})
		return openTenant(t, path)
	}},
	{"Open whose engine names the file in its own text, spelled another way", syscall.EIO, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(p string) error {
			return fmt.Errorf("open %s: %w", filepath.Dir(p)+"/./"+filepath.Base(p), syscall.EIO)
		})
		return openTenant(t, path)
	}},
	{"Open whose engine reads no meta, in text naming the file", bolttable.ErrReadFault, func(t *testing.T, path string) error {
		createAt(t, path)
		failEngineOpen(t, func(p string) error { return fmt.Errorf("%w: %s/./app.db", bolterrors.ErrInvalid, filepath.Dir(p)) })
		err := openTenant(t, path)
		if errors.Is(err, bolterrors.ErrInvalid) {
			t.Errorf("err = %v, want no engine error in the chain", err)
		}
		return err
	}},
	{"an Update whose page write fails", syscall.EIO, func(t *testing.T, path string) error {
		return updateFailing(t, path, &fs.PathError{Op: "write", Path: path, Err: syscall.EIO})
	}},
	{"an Update whose file cannot grow", bolttable.ErrCommit, func(t *testing.T, path string) error {
		return updateFailing(t, path, fmt.Errorf("file resize error: %s", &fs.PathError{Op: "truncate", Path: path, Err: syscall.EFBIG}))
	}},
	{"a Close whose engine close fails", syscall.EIO, func(t *testing.T, path string) error {
		createAt(t, path)
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(bolttable.SetEngineClose(func(error) error {
			return fmt.Errorf("db file close: %w", &fs.PathError{Op: "close", Path: path, Err: syscall.EIO})
		}))
		err = db.Close(closeContext(t))
		if !errors.Is(err, bolttable.ErrCloseFailed) {
			t.Errorf("Close = %v, want ErrCloseFailed", err)
		}
		return err
	}},
	{"a Close whose engine close fails with an error of an incomparable type", syscall.EIO, func(t *testing.T, path string) error {
		createAt(t, path)
		db, err := bolttable.Open(t.Context(), path, storeSchema(t), storeOptions())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(bolttable.SetEngineClose(func(error) error {
			return fmt.Errorf("db file close %s: %w", path, closeFaults{syscall.EIO})
		}))
		err = db.Close(closeContext(t))
		if !errors.Is(err, bolttable.ErrCloseFailed) || !errors.Is(err, syscall.EIO) {
			t.Errorf("Close = %v, want ErrCloseFailed over the errno", err)
		}
		return err
	}},
	{"TakeCopy whose copy write fails", syscall.EIO, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCopyCommitHook(func(int) error { return &fs.PathError{Op: "write", Path: path, Err: syscall.EIO} }))
		return takeCopyOf(t, path)
	}},
	{"TakeCopy whose copy write runs out of space", bolttable.ErrNoSpace, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCopyCommitHook(func(int) error { return &fs.PathError{Op: "write", Path: path, Err: syscall.ENOSPC} }))
		err := takeCopyOf(t, path)
		if !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("TakeCopy = %v, want ENOSPC", err)
		}
		return err
	}},
	{"TakeCopy whose pending file's commit runs out of space", bolttable.ErrNoSpace, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCommitPending(func(*os.File) error {
			return fmt.Errorf("filesafe: sync: %w", &fs.PathError{Op: "sync", Path: path, Err: syscall.ENOSPC})
		}))
		err := takeCopyOf(t, path)
		if !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("TakeCopy = %v, want ENOSPC", err)
		}
		return err
	}},
	{"TakeCopy whose pending file's sync runs out of space", bolttable.ErrNoSpace, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCommitPending(func(*os.File) error {
			return &syncFailure{name: path, err: &fs.PathError{Op: "sync", Path: path, Err: syscall.ENOSPC}}
		}))
		err := takeCopyOf(t, path)
		if !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("TakeCopy = %v, want ENOSPC", err)
		}
		return err
	}},
	{"TakeCopy whose pending file's sync runs out of quota", bolttable.ErrNoSpace, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCommitPending(func(*os.File) error {
			return &syncFailure{name: path, err: &fs.PathError{Op: "sync", Path: path, Err: syscall.EDQUOT}}
		}))
		err := takeCopyOf(t, path)
		if !errors.Is(err, syscall.EDQUOT) {
			t.Errorf("TakeCopy = %v, want EDQUOT", err)
		}
		return err
	}},
	{"TakeCopy whose pending file's sync fails, the file named only by Name", syscall.EIO, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCommitPending(func(*os.File) error { return &syncFailure{name: path, err: syscall.EIO} }))
		return takeCopyOf(t, path)
	}},
	{"TakeCopy whose pending file's commit runs out of quota", bolttable.ErrNoSpace, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCommitPending(func(*os.File) error { return &fs.PathError{Op: "sync", Path: path, Err: syscall.EDQUOT} }))
		err := takeCopyOf(t, path)
		if !errors.Is(err, syscall.EDQUOT) {
			t.Errorf("TakeCopy = %v, want EDQUOT", err)
		}
		return err
	}},
	{"Create whose birth commit fails", syscall.EIO, func(t *testing.T, path string) error {
		t.Cleanup(bolttable.SetCommitHook(func(func() error) error { return &fs.PathError{Op: "write", Path: path, Err: syscall.EIO} }))
		db, err := bolttable.Create(t.Context(), path, storeSchema(t), storeOptions(), nil)
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrCommit) {
			t.Errorf("Create = %v, want ErrCommit", err)
		}
		return err
	}},
	{"TryLockPath of a held lock", bolttable.ErrLocked, func(t *testing.T, path string) error {
		l, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Release() })
		second, err := bolttable.TryLockPath(path, nil)
		releaseIfHeld(t, second)
		if !errors.Is(err, gofilesafe.ErrLeaseHeld) {
			t.Errorf("TryLockPath = %v, want filesafe's ErrLeaseHeld kept", err)
		}
		return err
	}},
	{"a lease that raced, with an operating system error naming the lock", syscall.ESTALE, func(t *testing.T, path string) error {
		err := bolttable.LeaseError(fmt.Errorf("%w: %w", gofilesafe.ErrRaced, &fs.PathError{Op: "open", Path: path + ".lock", Err: syscall.ESTALE}))
		if !errors.Is(err, bolttable.ErrLocked) || !errors.Is(err, gofilesafe.ErrRaced) {
			t.Errorf("LeaseError = %v, want ErrLocked and ErrRaced", err)
		}
		return err
	}},
	{"TakeCopy whose engines' closes fail", syscall.EIO, func(t *testing.T, path string) error {
		createAt(t, path)
		t.Cleanup(bolttable.SetEngineClose(func(error) error {
			return fmt.Errorf("db file close: %w", &fs.PathError{Op: "close", Path: path, Err: syscall.EIO})
		}))
		return underLock(t, path, func(l *bolttable.Lock) error {
			_, err := l.TakeCopy(t.Context(), gen)
			return err
		})
	}},
	{"DiskFree of a store whose directory moved", syscall.ENOENT, func(t *testing.T, path string) error {
		createAt(t, path)
		db := openStore(t, path)
		dir := filepath.Dir(path)
		if err := os.Rename(dir, filepath.Join(filepath.Dir(dir), "moved")); err != nil {
			t.Fatal(err)
		}
		_, err := db.DiskFree()
		return err
	}},
	{"Open of a relative path whose working directory was removed", bolttable.ErrMisuse, func(t *testing.T, path string) error {
		dir := filepath.Dir(path)
		t.Chdir(dir)
		if err := os.Remove(dir); err != nil {
			t.Fatal(err)
		}
		_, err := bolttable.Open(t.Context(), filepath.Base(path), storeSchema(t), storeOptions())
		var se *os.SyscallError
		if !errors.Is(err, syscall.ENOENT) || errors.As(err, &se) {
			t.Errorf("Open = %v, want ENOENT kept and no *os.SyscallError", err)
		}
		return err
	}},
	{"FilesystemAt of a regular file", bolttable.ErrMisuse, func(t *testing.T, path string) error {
		createAt(t, path)
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		_, err = bolttable.FilesystemAt(f)
		return err
	}},
	{"FilesystemAt of a closed directory", fs.ErrClosed, func(t *testing.T, path string) error {
		d, err := os.Open(filepath.Dir(path))
		if err != nil {
			t.Fatal(err)
		}
		_ = d.Close()
		_, err = bolttable.FilesystemAt(d)
		return err
	}},
}

type closeFaults []error

func (c closeFaults) Error() string   { return errors.Join(c...).Error() }
func (c closeFaults) Unwrap() []error { return c }

// syncFailure is shaped as filesafe's *WriteError for a failed sync: its
// text names no file, Name answers the file, and it wraps the operating
// system's error.
type syncFailure struct {
	name string
	err  error
}

func (e *syncFailure) Error() string {
	var errno syscall.Errno
	errors.As(e.err, &errno)
	return "filesafe: sync temp file: " + errno.Error()
}
func (e *syncFailure) Name() string  { return e.name }
func (e *syncFailure) Unwrap() error { return e.err }

// TestFailuresNameNoPath drives every failure that names no file of the
// caller's own under a directory named like a secret: each matches its
// error, and no rendering of it, nor of any error errors.As reaches below
// it, carries the caller's directory.
func TestFailuresNameNoPath(t *testing.T) {
	for _, f := range pathFreeFailures {
		t.Run(f.name, func(t *testing.T) {
			err := f.drive(t, tenantStore(t))
			if !errors.Is(err, f.want) {
				t.Fatalf("err = %v, want %v", err, f.want)
			}
			eachInTree(err, func(e error) { assertRendersNoTenant(t, e) })
		})
	}
}
