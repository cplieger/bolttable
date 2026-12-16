//go:build !linux

package main

import (
	"errors"
	"fmt"
	"os"
)

func openPrivate(dir string) (*os.Root, string, error) {
	return nil, "", fmt.Errorf("%s: private directories are opened on Linux only: %w", dir, errors.ErrUnsupported)
}
