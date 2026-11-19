//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package bolttable

import (
	"os"

	"golang.org/x/sys/unix"
)

// unlockBolt releases bbolt's flock on its data file f
// (https://github.com/etcd-io/bbolt/blob/v1.5.0/bolt_unix.go#L50).
func unlockBolt(f *os.File) { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN) }
