package main

import (
	"fmt"
	"os"
	"syscall"
)

// checkPrivateWork refuses a working directory another user could change:
// one not owned by this process's user, or with any group or other
// access.
func checkPrivateWork(dir string) error {
	fi, err := os.Lstat(dir) //nolint:gosec,nolintlint // the operator's working directory
	if err != nil {
		return err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	switch {
	case !fi.IsDir():
		return fmt.Errorf("%s is not a directory", dir)
	case !ok || int(st.Uid) != os.Geteuid():
		return fmt.Errorf("%s is not owned by uid %d", dir, os.Geteuid())
	case fi.Mode().Perm()&0o077 != 0:
		return fmt.Errorf("%s has mode %#o, open to other users", dir, fi.Mode().Perm())
	}
	return nil
}
