package main

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// ficlone is Linux's FICLONE ioctl (linux/fs.h), a copy-on-write clone on
// filesystems that share extents (XFS, btrfs).
const ficlone = 0x40049409

// The lseek whence values of Linux that find a file's data and holes.
const (
	seekData = 3
	seekHole = 4
)

// cloneFile makes dst a copy of src: a clone where the filesystem shares
// extents, else a copy of src's data regions that keeps its holes, so a
// disposable copy of a sparse image costs what the image holds.
func cloneFile(dst, src string) error {
	out, err := os.OpenFile(dst, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	return cloneInto(out, src)
}

// cloneInto makes out, an empty file, a copy of src as cloneFile does, and
// closes it.
func cloneInto(out *os.File, src string) error {
	in, err := os.Open(src)
	if err != nil {
		_ = out.Close()
		return err
	}
	defer func() { _ = in.Close() }()
	if err := clone(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func clone(out, in *os.File) error {
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, out.Fd(), ficlone, in.Fd()); errno == 0 {
		return nil
	}
	fi, err := in.Stat()
	if err != nil {
		return err
	}
	size := fi.Size()
	for off := int64(0); off < size; {
		start, err := in.Seek(off, seekData)
		if errors.Is(err, syscall.ENXIO) {
			break
		}
		if err != nil {
			return err
		}
		end, err := in.Seek(start, seekHole)
		if err != nil {
			return err
		}
		if _, err := in.Seek(start, io.SeekStart); err != nil {
			return err
		}
		if _, err := out.Seek(start, io.SeekStart); err != nil {
			return err
		}
		if _, err := io.CopyN(out, in, end-start); err != nil {
			return err
		}
		off = end
	}
	return out.Truncate(size)
}
