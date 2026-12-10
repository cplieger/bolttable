package snapshot

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/filesafe"
)

// fileOps is every file operation the offline engine makes on a part's
// files, so a test double can record each call or fail it.
type fileOps interface {
	// makeParent creates dir at 0700 when it is missing, so a restore onto
	// a new host's empty volume can take its lease.
	makeParent(dir string) error
	tryLock(path string) (*bolttable.Lock, error)
	lstat(path string) (fs.FileInfo, error)
	installMark(l *bolttable.Lock) (record []byte, ok bool, err error)
	install(l *bolttable.Lock, name string) error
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

func (osOps) makeParent(dir string) error {
	if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
		return nil // the lease's own checks judge what stands there
	}
	_, err := filesafe.EnsurePrivateDir(dir)
	return err
}

func (osOps) lstat(path string) (fs.FileInfo, error) { return os.Lstat(path) }

func (osOps) tryLock(path string) (*bolttable.Lock, error) { return bolttable.TryLockPath(path) }

func (osOps) installMark(l *bolttable.Lock) (record []byte, ok bool, err error) {
	return l.InstallMark()
}

func (osOps) install(l *bolttable.Lock, name string) error { return l.Install(name) }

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
