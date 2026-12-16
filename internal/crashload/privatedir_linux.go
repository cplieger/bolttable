package main

import (
	"errors"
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

var errMoved = errors.New("the directory moved while it was opened")

// openPrivate makes dir if it is missing and opens its resolved name as a
// directory, never following a symlink at the last component, so a FIFO
// swapped in fails the open instead of blocking it. /proc/self/fd names the
// descriptor, not the path, so the root reopened through it holds the
// directory opened, and its kernel name must be the resolved one, which
// refuses an ancestor swapped meanwhile. It answers the root, checked
// private, and the resolved name: the kernel reports loop backing files
// and mount points resolved, so the run's names are too.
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
		err = fmt.Errorf("%s: %w to %s", abs, errMoved, name)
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
