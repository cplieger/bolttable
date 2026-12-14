//go:build !linux

package main

import (
	"errors"
	"fmt"
)

func inode(path string) (uint64, error) {
	return 0, fmt.Errorf("%s: inode numbers are read on Linux only: %w", path, errors.ErrUnsupported)
}
