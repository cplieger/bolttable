//go:build !linux

package main

import (
	"io"
	"os"
)

// cloneFile makes dst a copy of src.
func cloneFile(dst, src string) error {
	out, err := os.OpenFile(dst, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	return cloneInto(out, src)
}

// cloneInto makes out, an empty file, a copy of src, and closes it.
func cloneInto(out *os.File, src string) error {
	in, err := os.Open(src)
	if err != nil {
		_ = out.Close()
		return err
	}
	defer func() { _ = in.Close() }()
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
