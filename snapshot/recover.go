package snapshot

import (
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"

	"github.com/cplieger/bolttable"
)

// Recover is the first call of a start, before any handle opens. It
// refuses Paths that name no file or two names on one file, makes each live
// path's missing parent directory at 0700, takes the three live paths' locks
// (each part's Live adopts its own through Files.Lock), then finishes a
// committed operation or discards an uncommitted one's staging, as Outcome
// reports. Its one error besides refused Paths is a lock another process
// holds (bolttable.ErrLocked), with nothing touched; a state it can neither
// finish nor discard answers Files whose Outcome is Blocked.
func Recover(p Paths) (*Files, error) { //nolint:gocritic // hugeParam: one call per start
	return recoverFiles(&p, osFS{})
}

func recoverFiles(p *Paths, fsy fsys) (*Files, error) {
	paths, err := p.resolve()
	if err != nil {
		return nil, err
	}
	f := &Files{paths: paths, locks: map[string]*bolttable.Lock{}, fs: fsy}
	var failed lockFailures
	// A path whose directory exists is locked before any directory is
	// made, so a held lock refuses with nothing made.
	var unmade []string
	for _, part := range partOrder {
		if _, err := fsy.lstat(filepath.Dir(paths.live(part))); err != nil {
			unmade = append(unmade, part)
			continue
		}
		if err := f.take(part, &failed); err != nil {
			return nil, err
		}
	}
	for _, part := range unmade {
		dir := filepath.Dir(paths.live(part))
		if err := fsy.mkdirPrivate(dir); err != nil {
			failed.add(dir, fmt.Errorf("snapshot: make the directory %s: %w", dir, err))
			continue
		}
		if err := f.take(part, &failed); err != nil {
			return nil, err
		}
	}
	r := failed.result()
	if r == nil {
		r = recoverState(fsy, &f.paths, moveDirect, slog.Default())
	}
	f.apply(r)
	if b := r.outcome.Blocked; b != nil {
		logBlocked(slog.Default(), b)
	}
	return f, nil
}

// lockFailures are the live paths whose lock could not be taken for a
// reason other than another holder.
type lockFailures struct {
	paths []string
	errs  []error
}

func (l *lockFailures) add(path string, err error) {
	l.paths = append(l.paths, path)
	l.errs = append(l.errs, err)
}

// result is the finish_failed state of the failures, nil for none.
func (l *lockFailures) result() *result {
	if len(l.paths) == 0 {
		return nil
	}
	return blockedAt(stepRead, &Blocked{State: stateFinishFailed, Paths: l.paths, Err: errors.Join(l.errs...)})
}

// take takes part's lock. Another holder releases every lock f took and
// answers the refusal; any other failure is recorded in failed, leaving
// the part's lock untaken.
func (f *Files) take(part string, failed *lockFailures) error {
	live := f.paths.live(part)
	l, err := bolttable.LockPath(live, 0)
	switch {
	case errors.Is(err, bolttable.ErrLocked):
		return errors.Join(lockedError(live, err), f.Close())
	case err != nil:
		failed.add(live, err)
	default:
		f.locks[part] = l
	}
	return nil
}

// lockedError is the refusal of live's lock, which another process holds.
func lockedError(live string, err error) error {
	return fmt.Errorf("snapshot: %s is locked by another process, is the app running?: %w", live, err)
}
