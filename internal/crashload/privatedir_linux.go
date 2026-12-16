package main

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"syscall"

	"github.com/cplieger/go/filesafe"
)

// pinHook, when set, runs between resolving a directory's name and
// opening it, where a test replaces the directory.
var pinHook func()

// openPrivate makes dir if it is missing, resolves its name, opens it as a
// directory without following a symlink at its last component, and
// proves the directory opened one only the effective user can enter, with
// the resolved name as its kernel name. It answers that directory and the
// name, so a replacement of dir after the resolve is refused or is the
// directory checked: a FIFO fails the open instead of blocking it. The
// kernel reports loop backing files and mount points resolved, so the
// run's names are too.
func openPrivate(dir string) (*os.Root, string, error) {
	abs, err := filepath.Abs(dir)
	if err == nil {
		err = os.MkdirAll(abs, 0o700) //nolint:gosec // a directory the operator named
	}
	if err == nil {
		abs, err = filepath.EvalSymlinks(abs)
	}
	if err != nil {
		return nil, "", err
	}
	if pinHook != nil {
		pinHook()
	}
	fd, err := syscall.Open(abs, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, "", &fs.PathError{Op: "open", Path: abs, Err: err}
	}
	defer func() { _ = syscall.Close(fd) }()
	handle := "/proc/self/fd/" + strconv.Itoa(fd)
	name, err := os.Readlink(handle)
	if err == nil && name != abs {
		err = fmt.Errorf("%s moved to %s while it was opened", abs, name)
	}
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(handle)
	if err != nil {
		return nil, "", err
	}
	if err := filesafe.CheckPrivateDirInRoot(root, "."); err != nil {
		_ = root.Close()
		return nil, "", err
	}
	return root, abs, nil
}
