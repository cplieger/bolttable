//go:build !linux

package bolttable_test

import (
	"errors"
	"testing"
)

func TestUnsupportedPlatform(t *testing.T) {
	refusedTouchingNothing(t, errors.ErrUnsupported)
}
