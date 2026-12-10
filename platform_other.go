//go:build !linux

package bolttable

import (
	"context"
	"errors"
	"fmt"
)

// errUnsupportedPlatform answers every entry point on a system other than
// Linux, which is the only one bolttable opens a store on.
var errUnsupportedPlatform = fmt.Errorf("bolttable: stores open on Linux only: %w", errors.ErrUnsupported)

func lockPath(context.Context, string, bool) (*Lock, error) { return nil, errUnsupportedPlatform }

func openStore(context.Context, string, *Schema, Options, *birth) (*DB, error) {
	return nil, errUnsupportedPlatform
}

func openReadOnly(context.Context, string, *Schema, ReadOptions) (*ReadDB, error) {
	return nil, errUnsupportedPlatform
}
