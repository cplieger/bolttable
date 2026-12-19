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
// check, logs who else can reach it through l and answers that reach. A
// refusal, a missing file and any other failure are a *FileError with
// FileData; the file is left as it was.
func openDataFile(dir *os.Root, name string, flag int, l *slog.Logger) (*os.File, *filesafe.Reach, error) {
	f, err := ownedfile.Open(dir, name, flag)
	if err != nil {
		var refused *ownedfile.Error
		if errors.As(err, &refused) && refused.Check == ownedfile.CheckBaseName {
			return nil, nil, fmt.Errorf("%w: the data file's name is not one base name", ErrMisuse)
		}
		return nil, nil, fileError(FileData, "", err)
	}
	return f, warnReach(l, f, "data", false), nil
}

// warnReach logs who besides its owner can reach the file f is open on,
// named by file, as a warning, never a refusal, and answers that reach; a
// reach it cannot read, or none beside a mode not stored, is unproven.
func warnReach(l *slog.Logger, f *os.File, file string, notStored bool) *filesafe.Reach {
	reach, err := reachOf(f)
	if err != nil || (reach == nil && notStored) {
		reach = &filesafe.Reach{Kind: filesafe.ReachUnproven}
	}
	return logReach(l, file, reach)
}

// leaseReach logs who besides its owner can reach the lock file, judged
// on the descriptor the lease holds, and answers that reach; one it cannot
// read is unproven.
func (l *Lock) leaseReach(lg *slog.Logger) *filesafe.Reach {
	reach, err := leaseReachOf(l.lease)
	if err != nil {
		reach = &filesafe.Reach{Kind: filesafe.ReachUnproven}
	}
	return logReach(lg, "lock", reach)
}

func logReach(l *slog.Logger, file string, reach *filesafe.Reach) *filesafe.Reach {
	if reach != nil {
		eventFileReachable.log(l, file, reach.String())
	}
	return reach
}

// The grant values of health's data_reach_wide code, in the order
// https://github.com/cplieger/go/blob/dev/health/docs/conditions.md gives.
const (
	grantGroup, grantOther                        = "group", "other"
	grantACLUser, grantACLGroup, grantACLEveryone = "acl_user", "acl_group", "acl_everyone"
	grantUnproven                                 = "unproven"
)

// grantOf is health's data_reach_wide grant for reach, as PathReach says.
func grantOf(reach *filesafe.Reach) string {
	const (
		mode = filesafe.PrincipalGroupBits | filesafe.PrincipalOtherBits
		list = filesafe.PrincipalNamedUser | filesafe.PrincipalNamedGroup | filesafe.PrincipalOwningGroup | filesafe.PrincipalEveryone
	)
	p := reach.Principals
	switch {
	case reach.Kind == filesafe.ReachUnproven, p == 0, p&^(mode|list) != 0, p&mode != 0 && p&list != 0:
		return grantUnproven
	case p&filesafe.PrincipalOtherBits != 0:
		return grantOther
	case p&filesafe.PrincipalGroupBits != 0:
		return grantGroup
	case p&filesafe.PrincipalEveryone != 0:
		return grantACLEveryone
	case p&(filesafe.PrincipalNamedGroup|filesafe.PrincipalOwningGroup) != 0:
		return grantACLGroup
	}
	return grantACLUser
}

// enforceMode is filesafe.EnforceMode; tests replace it.
var enforceMode = filesafe.EnforceMode

// reachOf and leaseReachOf are filesafe's reach probes; tests replace them.
var (
	reachOf      = filesafe.ReachOf
	leaseReachOf = (*filesafe.Lease).Reach
)

// ownerOnly requests mode 0600 for the new file f, logs who else can
// still reach it, named by file, and answers that reach. A mode the
// filesystem did not store, or a chmod it answered EPERM, is reported,
// never refused.
func ownerOnly(l *slog.Logger, f *os.File, file string) (*filesafe.Reach, error) {
	_, err := enforceMode(f, 0o600)
	notStored := errors.Is(err, filesafe.ErrModeNotStored) || errors.Is(err, unix.EPERM)
	if err != nil && !notStored {
		return nil, err
	}
	return warnReach(l, f, file, notStored), nil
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
