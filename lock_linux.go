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

// Use one directory anchor for lease acquisition and later file opens
// so both resolve relative to the same opened directory.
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

// Classify contention first so an ended lease wait can report both
// ErrLocked and the context error.
func leaseError(ctx context.Context, name string, err error) error {
	switch {
	case errors.Is(err, filesafe.ErrLeaseHeld), errors.Is(err, filesafe.ErrRaced):
		return fmt.Errorf("%w: %w", ErrLocked, free(err))
	case endedBy(ctx, err):
		return free(err)
	}
	return fileError(FileLock, name, err)
}

// Probe the opened descriptor so the warning describes that file.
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

// A nil reach result is inconclusive when the mode request failed.
func warnReach(l *slog.Logger, f *os.File, file string, notStored bool) *filesafe.Reach {
	reach, err := reachOf(f)
	if err != nil || (reach == nil && notStored) {
		reach = &filesafe.Reach{Kind: filesafe.ReachUnproven}
	}
	return logReach(l, file, reach)
}

// Probe the lease to avoid reopening a potentially replaced name.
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

// Tolerate EPERM and ErrModeNotStored so creation can proceed with
// a reach warning when owner-only mode cannot be confirmed.
func ownerOnly(l *slog.Logger, f *os.File, file string) (*filesafe.Reach, error) {
	_, err := enforceMode(f, 0o600)
	notStored := errors.Is(err, filesafe.ErrModeNotStored) || errors.Is(err, unix.EPERM)
	if err != nil && !notStored {
		return nil, err
	}
	return warnReach(l, f, file, notStored), nil
}

// Free the engine lock without calling back into the abandoned engine.
func releaseEngineFile(f *os.File) {
	if f == nil {
		return
	}
	_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
	_ = f.Close()
}

// LockWait applies to the lease. Engine contention must fail fast.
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
