package ownedfile_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2/internal/ownedfile"
)

// otherUID owns the files the root-only arms plant.
const otherUID = 65534

const content = "owned bytes"

// within fails the test when f has not returned in 5 s, so a FIFO that
// blocks the open fails rather than hangs.
func within(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the open did not return within 5 s")
	}
}

func openRoot(t *testing.T, dir string) *os.Root {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

func writeFile(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func mkfifo(t *testing.T, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
}

// nonblocking reads O_NONBLOCK off f's descriptor without changing it, as
// f.Fd would.
func nonblocking(t *testing.T, f *os.File) bool {
	t.Helper()
	sc, err := f.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var flags uintptr
	var errno syscall.Errno
	if err := sc.Control(func(fd uintptr) {
		flags, _, errno = syscall.Syscall(syscall.SYS_FCNTL, fd, syscall.F_GETFL, 0)
	}); err != nil {
		t.Fatal(err)
	}
	if errno != 0 {
		t.Fatal(errno)
	}
	return flags&syscall.O_NONBLOCK != 0
}

func unchanged(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode() != mode {
		t.Errorf("%s has mode %v, want %v", path, fi.Mode(), mode)
	}
	if fi.Mode().IsRegular() {
		if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, []byte(content)) {
			t.Errorf("%s holds %q (%v), want %q", path, b, err, content)
		}
	}
}

func refusedNaming(t *testing.T, err error, check ownedfile.Check, path string) {
	t.Helper()
	if !errors.Is(err, ownedfile.ErrRefused) {
		t.Fatalf("err = %v, want ErrRefused", err)
	}
	var re *ownedfile.Error
	if !errors.As(err, &re) || re.Check != check || re.Path != path {
		t.Errorf("err = %#v, want an *Error with check %q and path %q", re, check, path)
	}
	if msg := err.Error(); !strings.Contains(msg, string(check)) || !strings.Contains(msg, path) {
		t.Errorf("%q names neither the check %q nor the path %q", msg, check, path)
	}
	if strings.Contains(err.Error(), content) {
		t.Errorf("%q holds the file's bytes", err)
	}
}

func TestOpenedHandleChecks(t *testing.T) {
	refusals := []struct {
		name  string
		check ownedfile.Check
		root  bool
		plant       func(t *testing.T, dir, path string)
		mode        os.FileMode
	}{
		{"symlink", ownedfile.CheckSymlink, false, func(t *testing.T, dir, path string) {
			writeFile(t, filepath.Join(t.TempDir(), "target"), 0o600)
			if err := os.Symlink(filepath.Join(dir, "elsewhere"), path); err != nil {
				t.Fatal(err)
			}
		}, os.ModeSymlink | 0o777},
		{"fifo", ownedfile.CheckRegular, false, func(t *testing.T, _, path string) { mkfifo(t, path) }, os.ModeNamedPipe | 0o600},
		{"directory", ownedfile.CheckRegular, false, func(t *testing.T, _, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		}, os.ModeDir | 0o700},
		{"mode 0640", ownedfile.CheckMode, false, func(t *testing.T, _, path string) { writeFile(t, path, 0o640) }, 0o640},
		{"owned by another user", ownedfile.CheckOwner, true, func(t *testing.T, _, path string) {
			writeFile(t, path, 0o600)
			if err := os.Lchown(path, otherUID, otherUID); err != nil {
				t.Fatal(err)
			}
		}, 0o600},
	}
	for _, c := range refusals {
		t.Run("Open refuses "+c.name, func(t *testing.T) {
			if c.root && os.Geteuid() != 0 {
				t.Skip("owner arm runs as root; the mode arm is its unprivileged witness")
			}
			dir := t.TempDir()
			path := filepath.Join(dir, "x.db")
			c.plant(t, dir, path)
			opens, closes, restore := ownedfile.CountDescriptors()
			defer restore()
			var err error
			within(t, func() {
				var f *os.File
				f, err = ownedfile.Open(openRoot(t, dir), "x.db", os.O_RDONLY)
				if f != nil {
					t.Error("a refused open answered a file")
					_ = f.Close()
				}
			})
			refusedNaming(t, err, c.check, path)
			if o, cl := opens(), closes(); o != cl {
				t.Errorf("%d descriptors opened, %d closed", o, cl)
			}
			unchanged(t, path, c.mode)
		})
	}

	t.Run("Open opens an owner-only regular file blocking", func(t *testing.T) {
		dir := t.TempDir()
		writeFile(t, filepath.Join(dir, "x.db"), 0o600)
		f, err := ownedfile.Open(openRoot(t, dir), "x.db", os.O_RDWR)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		if nonblocking(t, f) {
			t.Error("O_NONBLOCK is still set on the descriptor")
		}
		if b, err := os.ReadFile(f.Name()); err != nil || string(b) != content {
			t.Errorf("Name %q reads %q (%v)", f.Name(), b, err)
		}
	})

	inputs := []struct {
		name  string
		root  bool
		plant func(t *testing.T, path string)
	}{
		{"mode 0644", false, func(t *testing.T, path string) { writeFile(t, path, 0o644) }},
		{"owned by another user", true, func(t *testing.T, path string) {
			writeFile(t, path, 0o644)
			if err := os.Chown(path, otherUID, otherUID); err != nil {
				t.Fatal(err)
			}
		}},
		{"symlink to a regular file", false, func(t *testing.T, path string) {
			target := filepath.Join(t.TempDir(), "archive")
			writeFile(t, target, 0o644)
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, c := range inputs {
		t.Run("OpenInput opens "+c.name, func(t *testing.T) {
			if c.root && os.Geteuid() != 0 {
				t.Skip("owner arm runs as root")
			}
			path := filepath.Join(t.TempDir(), "archive.tar")
			c.plant(t, path)
			f, err := ownedfile.OpenInput(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = f.Close() }()
			if nonblocking(t, f) {
				t.Error("O_NONBLOCK is still set on the descriptor")
			}
			b := make([]byte, len(content))
			if _, err := f.ReadAt(b, 0); err != nil || string(b) != content {
				t.Errorf("read %q (%v)", b, err)
			}
		})
	}

	for _, c := range []struct {
		name  string
		plant func(t *testing.T, path string)
	}{
		{"fifo", func(t *testing.T, path string) { mkfifo(t, path) }},
		{"directory", func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run("OpenInput refuses "+c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "archive.tar")
			c.plant(t, path)
			opens, closes, restore := ownedfile.CountDescriptors()
			defer restore()
			var err error
			within(t, func() {
				var f *os.File
				f, err = ownedfile.OpenInput(path)
				if f != nil {
					t.Error("a refused open answered a file")
					_ = f.Close()
				}
			})
			refusedNaming(t, err, ownedfile.CheckRegular, path)
			if o, cl := opens(), closes(); o != cl {
				t.Errorf("%d descriptors opened, %d closed", o, cl)
			}
		})
	}

	t.Run("a missing file is no refusal", func(t *testing.T) {
		dir := t.TempDir()
		_, err := ownedfile.Open(openRoot(t, dir), "x.db", os.O_RDONLY)
		if !errors.Is(err, os.ErrNotExist) || errors.Is(err, ownedfile.ErrRefused) {
			t.Errorf("err = %v, want fs.ErrNotExist and no ErrRefused", err)
		}
		if _, err := ownedfile.OpenInput(filepath.Join(dir, "absent")); !errors.Is(err, os.ErrNotExist) || errors.Is(err, ownedfile.ErrRefused) {
			t.Errorf("OpenInput err = %v, want fs.ErrNotExist and no ErrRefused", err)
		}
	})
}

func TestOwnedOpenRefusesInRootSymlink(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "target"), 0o600)
	if err := os.Symlink("target", filepath.Join(dir, "x.db")); err != nil {
		t.Fatal(err)
	}
	root := openRoot(t, dir)
	_, err := ownedfile.Open(root, "x.db", os.O_RDONLY)
	refusedNaming(t, err, ownedfile.CheckSymlink, filepath.Join(dir, "x.db"))
	unchanged(t, filepath.Join(dir, "target"), 0o600)

	for _, name := range []string{"sub/x.db", "", ".", ".."} {
		_, err := ownedfile.Open(root, name, os.O_RDONLY)
		var re *ownedfile.Error
		if !errors.As(err, &re) || re.Check != ownedfile.CheckBaseName || !errors.Is(err, ownedfile.ErrRefused) {
			t.Errorf("Open(%q) err = %v, want ErrRefused naming %q", name, err, ownedfile.CheckBaseName)
		}
	}
}
