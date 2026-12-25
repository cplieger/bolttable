package snapshot

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/filesafe"
)

// fileOps is every file operation the offline engine makes on a part's
// files, so a test double can record each call or fail it.
type fileOps interface {
	// makeParent creates dir owner-only when it is missing, so a restore
	// onto a new host's empty volume can take its lease; who else can reach
	// it is logged through l.
	makeParent(dir string, l *slog.Logger) error
	tryLock(path string, l *slog.Logger) (*bolttable.Lock, error)
	installMark(l *bolttable.Lock) (record []byte, ok bool, err error)
	install(l *bolttable.Lock, base string) error
	// removeLive removes the live file at path and syncs its directory; a
	// file already gone counts as removed.
	removeLive(path string) error
	clearInstall(l *bolttable.Lock) error
	clearWork(l *bolttable.Lock) error
}

// ops is the engine's fileOps; tests replace it.
var ops fileOps = osOps{}

// osOps is fileOps over the core's *Lock methods and filesafe.
type osOps struct{}

func (osOps) makeParent(dir string, l *slog.Logger) error {
	if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
		return nil // the lease's own checks judge what stands there
	}
	_, err := filesafe.EnsurePrivateDir(dir, filesafe.WithLogger(l))
	return err
}

func (osOps) tryLock(path string, l *slog.Logger) (*bolttable.Lock, error) {
	return bolttable.TryLockPath(path, l)
}

func (osOps) installMark(l *bolttable.Lock) (record []byte, ok bool, err error) {
	return l.InstallMark()
}

func (osOps) install(l *bolttable.Lock, base string) error { return l.Install(base) }

func (osOps) removeLive(path string) error {
	dir := filepath.Dir(path)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	err = filesafe.RemoveFileInRoot(root, filepath.Base(path))
	if cerr := root.Close(); err == nil || errors.Is(err, fs.ErrNotExist) {
		err = cerr
	}
	if err != nil {
		return err
	}
	_, err = filesafe.SyncDir(dir)
	return err
}

func (osOps) clearInstall(l *bolttable.Lock) error { return l.ClearInstall() }

func (osOps) clearWork(l *bolttable.Lock) error { return l.ClearWork() }
