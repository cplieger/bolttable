package bolttable

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable/v2/internal/ownedfile"
	"github.com/cplieger/go/filesafe"
	"golang.org/x/sys/unix"
)

// lockPath applies the path rules, opens the parent directory as the
// anchor and takes the lease through it, waiting until ctx ends when wait
// is set.
func lockPath(ctx context.Context, path string, wait bool) (*Lock, error) {
	abs, err := storePath(path, true)
	if err != nil {
		return nil, err
	}
	lockFile := abs + lockSuffix
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, &FileError{Path: lockFile, Check: FileLock, Err: err}
	}
	name := filepath.Base(lockFile)
	var lease *filesafe.Lease
	if wait {
		lease, err = filesafe.AcquireLeaseInRoot(ctx, anchor, name)
	} else {
		lease, err = filesafe.TryLeaseInRoot(anchor, name)
	}
	if err != nil {
		_ = anchor.Close()
		return nil, leaseError(ctx, lockFile, err)
	}
	return &Lock{path: abs, anchor: anchor, lease: lease}, nil
}

// leaseError translates filesafe's answer at the boundary: contention
// becomes ErrLocked, a wait the context ended stays joined with its error,
// a context already done at the call is that context's error, and every
// other refusal of the lock file is a *FileError.
func leaseError(ctx context.Context, lockFile string, err error) error {
	switch {
	case errors.Is(err, filesafe.ErrLeaseHeld), errors.Is(err, filesafe.ErrRaced):
		return fmt.Errorf("%w: %w", ErrLocked, err)
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return err
	}
	return &FileError{Path: lockFile, Check: FileLock, Err: err}
}

// openDataFile opens the data file name in dir through the opened-handle
// check. A refusal, a missing file and any other failure are a *FileError
// with FileData; the file is left as it was.
func openDataFile(dir *os.Root, name string, flag int) (*os.File, error) {
	f, err := ownedfile.Open(dir, name, flag)
	if err != nil {
		var refused *ownedfile.Error
		if errors.As(err, &refused) && refused.Check == ownedfile.CheckBaseName {
			return nil, fmt.Errorf("%w: the data file's name is not one base name", ErrMisuse)
		}
		return nil, &FileError{Path: joinRoot(dir, name), Check: FileData, Err: err}
	}
	return f, nil
}

// releaseEngineFile unlocks and closes f, the descriptor an abandoned
// engine took, so the next open can lock the file: the engine's close is
// never called after its rollback panicked.
func releaseEngineFile(f *os.File) {
	if f == nil {
		return
	}
	_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
	_ = f.Close()
}

// lockData takes the data file's engine lock on f without waiting,
// exclusive for a writable open and shared for a read-only one; a lock
// another descriptor holds answers ErrLocked naming path.
func lockData(f *os.File, path string, exclusive bool) error {
	how := unix.LOCK_SH
	if exclusive {
		how = unix.LOCK_EX
	}
	err := unix.Flock(int(f.Fd()), how|unix.LOCK_NB)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, unix.EWOULDBLOCK):
		return fmt.Errorf("%w: %s: the data file's engine lock is held", ErrLocked, path)
	}
	return &FileError{Path: path, Check: FileData, Err: err}
}
