package bolttable

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// lockEvery is how long a waiting lock call pauses between two tries: a
// blocking flock could not be ended by a context.
const lockEvery = 20 * time.Millisecond

// lockPath applies the path rules, opens the parent directory as the
// anchor and takes the lease through it, waiting until ctx ends when wait
// is set.
func lockPath(ctx context.Context, path string, wait bool) (*Lock, error) {
	abs, err := storePath(path, true)
	if err != nil {
		return nil, err
	}
	name := filepath.Base(abs) + lockSuffix
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fileError(fileLock, abs+lockSuffix, err)
	}
	f, err := openFile(anchor, name, os.O_RDWR|os.O_CREATE)
	if err != nil {
		_ = anchor.Close()
		return nil, fileError(fileLock, abs+lockSuffix, err)
	}
	for err = flock(f, unix.LOCK_EX); wait && errors.Is(err, unix.EWOULDBLOCK) && ctx.Err() == nil; err = flock(f, unix.LOCK_EX) {
		select {
		case <-ctx.Done():
		case <-time.After(lockEvery):
		}
	}
	if err == nil {
		return &Lock{path: abs, anchor: anchor, file: f}, nil
	}
	_, _ = f.Close(), anchor.Close()
	if errors.Is(err, unix.EWOULDBLOCK) {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%w (%s): %w", ErrLocked, abs+lockSuffix, ctx.Err())
		}
		return nil, fmt.Errorf("%w (%s)", ErrLocked, abs+lockSuffix)
	}
	return nil, fileError(fileLock, abs+lockSuffix, err)
}

func flock(f *os.File, how int) error {
	for {
		if err := unix.Flock(int(f.Fd()), how|unix.LOCK_NB); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// What openFile refuses.
var (
	errLink       = errors.New("a symbolic link")
	errNotRegular = errors.New("not a regular file")
	errNotFolder  = errors.New("not a directory")
)

// openFile opens the regular file name in dir, made at 0600 with O_CREATE. A
// link is refused: an update puts a file in the name's place, and that would
// replace the link, not the file it leads to.
func openFile(dir *os.Root, name string, flag int) (*os.File, error) {
	named, err := dir.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist) && flag&os.O_CREATE != 0:
	case err != nil:
		return nil, err
	case named.Mode()&fs.ModeSymlink != 0:
		return nil, errLink
	case !named.Mode().IsRegular():
		return nil, errNotRegular
	}
	f, err := dir.OpenFile(name, flag, 0o600)
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err == nil && (!fi.Mode().IsRegular() || named != nil && !os.SameFile(named, fi)) {
		err = errNotRegular
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// openDataFile opens the data file name in dir and warns when every user of
// the machine can read it. A refusal, a missing file and any other failure are
// a *FileError with fileData; the file is left as it was.
func openDataFile(dir *os.Root, name string, flag int, l *slog.Logger) (*os.File, error) {
	f, err := openFile(dir, name, flag)
	if err != nil {
		return nil, fileError(fileData, filepath.Join(dir.Name(), name), err)
	}
	warnReadable(l, f)
	return f, nil
}

// warnReadable logs that every user of the machine can read f. Whom the
// group or an access list lets in is the choice of whoever runs the machine.
func warnReadable(l *slog.Logger, f *os.File) {
	if fi, err := f.Stat(); err == nil && fi.Mode().Perm()&0o004 != 0 {
		eventFileReadable.log(l, "file", f.Name())
	}
}

// ownerOnly gives the new file f to its owner alone, as far as the disk stores
// that; one that does not is warned of, never refused.
func ownerOnly(l *slog.Logger, f *os.File) error {
	if err := f.Chmod(0o600); err != nil && !errors.Is(err, fs.ErrPermission) && !errors.Is(err, errors.ErrUnsupported) {
		return err
	}
	warnReadable(l, f)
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

// lockLinger is how long an open that has the lease waits for the data file's
// own lock in any case: Linux can hold it a little longer than the process that
// was killed with it, and a Look holds it for its reading.
const lockLinger = 2 * time.Second

// lockDataSoon is lockData for a writable open, tried again for up to wait.
func lockDataSoon(ctx context.Context, f *os.File, wait time.Duration) error {
	for end := time.Now().Add(wait); ; time.Sleep(lockEvery) {
		err := lockData(f, true)
		if !errors.Is(err, ErrLocked) || time.Now().After(end) || ctx.Err() != nil {
			return err
		}
	}
}

// lockData takes the data file's engine lock on f without waiting,
// exclusive for a writable open and shared for a read-only one; a lock
// another descriptor holds answers ErrLocked.
func lockData(f *os.File, exclusive bool) error {
	how := unix.LOCK_SH
	if exclusive {
		how = unix.LOCK_EX
	}
	err := flock(f, how)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, unix.EWOULDBLOCK):
		return fmt.Errorf("%w: another program has %s open", ErrLocked, f.Name())
	}
	return fileError(fileData, f.Name(), err)
}

// syncDir makes dir's entries durable. Some file systems, mostly over a
// network, have no sync for a folder; nothing more can be done there. Tests
// replace it.
var syncDir = func(dir dirRoot) error {
	f, err := dir.Open(".")
	if err == nil {
		err = f.Sync()
		_ = f.Close()
	}
	if err == nil || errors.Is(err, syscall.EINVAL) || errors.Is(err, errors.ErrUnsupported) {
		return nil
	}
	return fileError(fileSync, dir.path("."), err)
}
