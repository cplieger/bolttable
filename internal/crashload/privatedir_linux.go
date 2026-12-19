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

var errReachable = errors.New("others can reach the directory")

// openPrivate makes dir if it is missing and opens its resolved name as a
// directory, never following a symlink at the last component, so a FIFO
// swapped in fails the open instead of blocking it. It refuses an opened
// directory whose kernel name differs from the resolved name. The root is
// reopened through /proc/self/fd,
// which names the descriptor, not the path. It answers the root, checked
// private, and the resolved name, the form the kernel reports loop backing
// files and mount points in.
func openPrivate(dir string) (*os.Root, string, error) {
	abs, err := absName(dir)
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
	reach, err := filesafe.CheckDataDirInRoot(root, ".")
	if err == nil && reach != nil {
		// Root hands names under it to losetup, mount and mkfs, so a
		// directory anyone else can reach is refused, not only reported.
		err = fmt.Errorf("%s: %w: %v", abs, errReachable, reach)
	}
	if err != nil {
		_ = root.Close()
		return nil, "", err
	}
	return root, abs, nil
}
