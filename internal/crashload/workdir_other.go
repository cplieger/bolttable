//go:build !linux

package main

import (
	"errors"
	"fmt"
)

// checkPrivateWork refuses every directory: the suite runs on Linux only.
func checkPrivateWork(dir string) error {
	return fmt.Errorf("%s: %w", dir, errors.ErrUnsupported)
}
