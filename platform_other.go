//go:build !linux

package bolttable

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
)

// errUnsupportedPlatform answers every entry point on a system other than
// Linux, which is the only one bolttable opens a store on.
var errUnsupportedPlatform = fmt.Errorf("bolttable: stores open on Linux only: %w", errors.ErrUnsupported)

func releaseEngineFile(*os.File) {}

func lockPath(context.Context, string, bool, *slog.Logger) (*Lock, error) {
	return nil, errUnsupportedPlatform
}

func openStore(context.Context, string, *Schema, *Options, *birth, openAs) (*DB, error) {
	return nil, errUnsupportedPlatform
}

func openReadOnly(context.Context, string, *Schema, ReadOptions) (*ReadDB, error) {
	return nil, errUnsupportedPlatform
}

func listCopies(string, *slog.Logger) ([]Copy, error) { return nil, errUnsupportedPlatform }

func (*Lock) workFile(string) (string, error) { return "", errUnsupportedPlatform }

func (*Lock) install(string) error { return errUnsupportedPlatform }

func (*Lock) markInstall([]byte) error { return errUnsupportedPlatform }

func (*Lock) installMark() (record []byte, ok bool, err error) {
	return nil, false, errUnsupportedPlatform
}

func (*Lock) clearInstall() error { return errUnsupportedPlatform }

func (*Lock) clearWork() error { return errUnsupportedPlatform }

func (*Lock) takeCopy(context.Context, string) (Copy, error) { return Copy{}, errUnsupportedPlatform }

func (*Lock) pruneCopies(int) error { return errUnsupportedPlatform }

var freeSpace = func(string) (int64, error) { return 0, errUnsupportedPlatform }

func readFilesystem(*os.File) (Filesystem, error) { return Filesystem{}, errUnsupportedPlatform }
