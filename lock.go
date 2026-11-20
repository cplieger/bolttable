package bolttable

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/cplieger/go/filesafe"
)

// Lock is the exclusive process lock on a database path, a filesafe lease on
// the file <path>.lock.
type Lock struct {
	lease *filesafe.Lease
	// live is the handle bound to the lock for its life, nil for none.
	live *Live
	// path is the lock file's absolute path.
	path     string
	mu       sync.Mutex
	inUse    bool
	released bool
}

// LockPath takes the exclusive lock on path, waiting up to wait: zero tries
// once, negative is an error, another holder fails it with ErrLocked, and a
// path naming no file (empty, or ending in a separator, "." or "..") fails
// before anything is created. The lock is a filesafe lease on <path>.lock,
// made at 0600 and never removed; a lock file that is a symlink, another
// user's or open to group or other is refused with filesafe's error. Pass the
// Lock as Options.Lock to Open path under it. Where a lease excludes, and the
// ErrUnsupported answer off flock platforms, is filesafe's docs/leases.md.
func LockPath(path string, wait time.Duration) (*Lock, error) {
	if err := checkPath(path); err != nil {
		return nil, err
	}
	if wait < 0 {
		return nil, fmt.Errorf("bolttable: negative lock wait %v", wait)
	}
	name, err := lockName(path)
	if err != nil {
		return nil, err
	}
	lease, err := takeLease(name, wait, false)
	if err != nil {
		return nil, err
	}
	return &Lock{lease: lease, path: name}, nil
}

// lockName is path's lock file, absolute because a lease takes no relative
// path.
func lockName(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", fmt.Errorf("bolttable: lock: %w", err)
	}
	return abs + ".lock", nil
}

// checkPath refuses a path that names no file: empty, ending in a separator,
// or ending in "." or "..". Its lock and temporary names derive from path, so
// each entry point runs it before touching the filesystem.
func checkPath(path string) error {
	if base := filepath.Base(path); path == "" || os.IsPathSeparator(path[len(path)-1]) || base == "." || base == ".." {
		return fmt.Errorf("bolttable: path %q names no file", path)
	}
	return nil
}

// readLock takes the shared lock on path when its lock file exists and
// returns what releases it. An absent lock file means no writer opened the
// path, so only bbolt's own shared lock on the data file applies; a shared
// lease never creates the lock file.
func readLock(path string, wait time.Duration) (func() error, error) {
	name, err := lockName(path)
	if err != nil {
		return nil, err
	}
	lease, err := takeLease(name, wait, true)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return func() error { return nil }, nil
	case err != nil:
		return nil, err
	}
	return func() error {
		if err := lease.Close(); err != nil {
			return fmt.Errorf("bolttable: release %s: %w", name, err)
		}
		return nil
	}, nil
}

// takeLease takes the lease on the lock file name, once when wait is zero,
// else retrying until wait has elapsed; another holder is ErrLocked.
func takeLease(name string, wait time.Duration, shared bool) (*filesafe.Lease, error) {
	var (
		lease *filesafe.Lease
		err   error
	)
	switch {
	case wait == 0 && shared:
		lease, err = filesafe.TrySharedLease(name)
	case wait == 0:
		lease, err = filesafe.TryLease(name)
	default:
		ctx, cancel := context.WithTimeout(context.Background(), wait)
		defer cancel()
		if shared {
			lease, err = filesafe.AcquireSharedLease(ctx, name)
		} else {
			lease, err = filesafe.AcquireLease(ctx, name)
		}
	}
	switch {
	case errors.Is(err, filesafe.ErrLeaseHeld):
		return nil, fmt.Errorf("%w: %w", ErrLocked, err)
	case err != nil:
		return nil, fmt.Errorf("bolttable: lock %s: %w", name, err)
	}
	return lease, nil
}

// Release releases the lock. A second Release returns nil. While an open DB
// runs under the lock (Options.Lock) or a Live holds it, Release fails and
// the lock stays held: Close the DB or the Live first.
func (l *Lock) Release() error { return ReleaseLocks(l) }

// ReleaseLocks releases every lock given or none: while an open DB or a Live
// holds any of them, it fails and every lock stays held. A nil or released
// lock is skipped.
func ReleaseLocks(locks ...*Lock) error {
	releaseMu.Lock()
	defer releaseMu.Unlock()
	held := lockEach(locks)
	defer func() {
		for _, l := range held {
			l.mu.Unlock()
		}
	}()
	for _, l := range held {
		if !l.released && (l.inUse || l.live != nil) {
			return fmt.Errorf("bolttable: release of %s, which an open DB or a Live holds", l.path)
		}
	}
	var errs []error
	for _, l := range held {
		if l.released {
			continue
		}
		l.released = true
		if err := l.lease.Close(); err != nil {
			errs = append(errs, fmt.Errorf("bolttable: release %s: %w", l.path, err))
		}
	}
	return errors.Join(errs...)
}

// lockEach takes the mutex of each distinct non-nil lock and answers them.
func lockEach(locks []*Lock) []*Lock {
	held := make([]*Lock, 0, len(locks))
	for _, l := range locks {
		if l == nil || slices.Contains(held, l) {
			continue
		}
		l.mu.Lock()
		held = append(held, l)
	}
	return held
}

// releaseMu serializes ReleaseLocks, the one caller holding several locks'
// mutexes at once, so two calls never take them in opposite orders.
var releaseMu sync.Mutex

// adopt marks l in use by an Open of path that the Live by runs, nil for
// none. A released lock or one for another path is the caller's bug; one in
// use backs another DB, and one bound to another Live, or to any Live when
// by is nil, backs that handle.
func (l *Lock) adopt(path string, by *Live) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(path); err != nil {
		return err
	}
	switch {
	case l.inUse:
		return fmt.Errorf("%w: %s backs another open DB", ErrLocked, l.path)
	case l.live != by:
		return fmt.Errorf("%w: %s backs a Live", ErrLocked, l.path)
	}
	l.inUse = true
	return nil
}

// bind binds l to live for the handle's life, until unbind: Release fails
// and only live's opens adopt it. It refuses l as adopt would, and a lock
// another Live holds.
func (l *Lock) bind(path string, live *Live) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.checkLocked(path); err != nil {
		return err
	}
	switch {
	case l.inUse:
		return fmt.Errorf("%w: %s backs another open DB", ErrLocked, l.path)
	case l.live != nil:
		return fmt.Errorf("%w: %s backs another Live", ErrLocked, l.path)
	}
	l.live = live
	return nil
}

func (l *Lock) unbind() {
	l.mu.Lock()
	l.live = nil
	l.mu.Unlock()
}

// checkLocked refuses a lease whose lock file is no longer at its path: a
// newcomer would lock the file there, so the lease excludes nobody.
func (l *Lock) checkLocked(path string) error {
	if l.released {
		return errors.New("bolttable: Open under a released Lock")
	}
	name, err := lockName(path)
	if err != nil {
		return err
	}
	if l.path != name {
		return fmt.Errorf("bolttable: Open of %s under the lock %s", path, l.path)
	}
	covers, err := l.lease.Covers()
	switch {
	case err != nil:
		return fmt.Errorf("bolttable: lock %s: %w", l.path, err)
	case !covers:
		return fmt.Errorf("bolttable: %s is no longer the lock file the Lock holds", l.path)
	}
	return nil
}

// free ends an adoption, leaving l held.
func (l *Lock) free() {
	l.mu.Lock()
	l.inUse = false
	l.mu.Unlock()
}
