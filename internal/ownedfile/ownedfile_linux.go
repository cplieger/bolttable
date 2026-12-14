//go:build linux

package ownedfile

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// The system calls, seams for the descriptor-counting tests.
var (
	openat  = syscall.Openat
	closeFD = syscall.Close
)

func openOwned(root *os.Root, name string, flag int) (*os.File, error) {
	path := filepath.Join(root.Name(), name)
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, &Error{Check: CheckBaseName, Path: path}
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer func() { _ = dir.Close() }()
	sc, err := dir.SyscallConn()
	if err != nil {
		return nil, err
	}
	fd, oerr := -1, error(nil)
	if err := sc.Control(func(dirfd uintptr) {
		fd, oerr = openat(int(dirfd), name, flag|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	}); err != nil {
		return nil, err
	}
	if errors.Is(oerr, syscall.ELOOP) {
		return nil, &Error{Check: CheckSymlink, Path: path}
	}
	if oerr != nil {
		return nil, &os.PathError{Op: "openat", Path: path, Err: oerr}
	}
	return checked(fd, path)
}

// checked applies the descriptor checks to fd and answers it as a
// blocking *os.File, or closes it.
func checked(fd int, path string) (*os.File, error) {
	var st syscall.Stat_t
	var refusal *Error
	switch err := syscall.Fstat(fd, &st); {
	case err != nil:
		refusal = &Error{Check: checkFstat, Path: path, Err: err}
	case st.Mode&syscall.S_IFMT != syscall.S_IFREG:
		refusal = &Error{Check: CheckRegular, Path: path}
	case st.Uid != uint32(os.Geteuid()): //nolint:gosec // a uid is never negative
		refusal = &Error{Check: CheckOwner, Path: path}
	case st.Mode&0o077 != 0:
		refusal = &Error{Check: CheckMode, Path: path}
	default:
		if err := syscall.SetNonblock(fd, false); err != nil {
			refusal = &Error{Check: checkBlocking, Path: path, Err: err}
		}
	}
	if refusal != nil {
		_ = closeFD(fd)
		return nil, refusal
	}
	return os.NewFile(uintptr(fd), path), nil
}
