package bolttable

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable/v2/internal/ownedfile"
	"github.com/cplieger/go/filesafe"
	"golang.org/x/sys/unix"
)

// lockPath applies the path rules, opens the parent directory as the
// anchor and takes the lease through it, waiting until ctx ends when wait
// is set.
func lockPath(ctx context.Context, path string, wait bool, logger *slog.Logger) (*Lock, error) {
	abs, err := storePath(path, true)
	if err != nil {
		return nil, err
	}
	name := filepath.Base(abs) + lockSuffix
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fileError(FileLock, name, err)
	}
	var lease *filesafe.Lease
	if wait {
		lease, err = filesafe.AcquireLeaseInRoot(ctx, anchor, name)
	} else {
		lease, err = filesafe.TryLeaseInRoot(anchor, name)
	}
	if err != nil {
		_ = anchor.Close()
		return nil, leaseError(ctx, name, err)
	}
	return &Lock{path: abs, anchor: anchor, lease: lease, logger: openLogger(logger, "")}, nil
}

// leaseError translates filesafe's answer at the boundary: contention
// becomes ErrLocked, a wait the context ended stays joined with its error,
// a context already done at the call is that context's error, and every
// other refusal of the lock file name is a *FileError.
func leaseError(ctx context.Context, name string, err error) error {
	switch {
	case errors.Is(err, filesafe.ErrLeaseHeld), errors.Is(err, filesafe.ErrRaced):
		return fmt.Errorf("%w: %w", ErrLocked, free(err))
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return free(err)
	}
	return fileError(FileLock, name, err)
}

// openDataFile opens the data file name in dir through the opened-handle
// check and logs who else can reach it through l. A refusal, a missing
// file and any other failure are a *FileError with FileData; the file is
// left as it was.
func openDataFile(dir *os.Root, name string, flag int, l *slog.Logger) (*os.File, error) {
	f, err := ownedfile.Open(dir, name, flag)
	if err != nil {
		var refused *ownedfile.Error
		if errors.As(err, &refused) && refused.Check == ownedfile.CheckBaseName {
			return nil, fmt.Errorf("%w: the data file's name is not one base name", ErrMisuse)
		}
		return nil, fileError(FileData, "", err)
	}
	warnReach(l, f, "data", false)
	return f, nil
}

// warnReach logs who besides its owner can reach the file f is open on,
// named by file, as a warning, never a refusal; a reach it cannot read,
// or none beside a mode not stored, is logged as unproven.
func warnReach(l *slog.Logger, f *os.File, file string, notStored bool) {
	reach, err := filesafe.ReachOf(f)
	if err != nil || (reach == nil && notStored) {
		reach = &filesafe.Reach{Kind: filesafe.ReachUnproven}
	}
	if reach != nil {
		eventFileReachable.log(l, file, reach.String())
	}
}

// enforceMode is filesafe.EnforceMode; tests replace it.
var enforceMode = filesafe.EnforceMode

// ownerOnly requests mode 0600 for the new file f and logs who else can
// still reach it, named by file. A mode the filesystem did not store, or a
// chmod it answered EPERM, is reported, never refused.
func ownerOnly(l *slog.Logger, f *os.File, file string) error {
	_, err := enforceMode(f, 0o600)
	notStored := errors.Is(err, filesafe.ErrModeNotStored) || errors.Is(err, unix.EPERM)
	if err != nil && !notStored {
		return err
	}
	warnReach(l, f, file, notStored)
	return nil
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
// another descriptor holds answers ErrLocked. path is f's relative to the
// data file's directory, "" for the data file.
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
		return fmt.Errorf("%w: the data file's engine lock is held", ErrLocked)
	}
	return fileError(FileData, path, err)
}
