package ownedfile

import "sync/atomic"

// CountDescriptors counts the descriptors Open and OpenInput open and close
// until restore is called.
func CountDescriptors() (opens, closes func() int, restore func()) {
	var o, c atomic.Int64
	prevOpen, prevOpenat, prevClose := open, openat, closeFD
	open = func(path string, flag int, perm uint32) (int, error) {
		fd, err := prevOpen(path, flag, perm)
		if err == nil {
			o.Add(1)
		}
		return fd, err
	}
	openat = func(dirfd int, path string, flag int, perm uint32) (int, error) {
		fd, err := prevOpenat(dirfd, path, flag, perm)
		if err == nil {
			o.Add(1)
		}
		return fd, err
	}
	closeFD = func(fd int) error {
		c.Add(1)
		return prevClose(fd)
	}
	return func() int { return int(o.Load()) }, func() int { return int(c.Load()) },
		func() { open, openat, closeFD = prevOpen, prevOpenat, prevClose }
}
