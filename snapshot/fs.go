package snapshot

import (
	"context"
	"io"
	"io/fs"
	"os"

	"github.com/cplieger/go/filesafe"
)

// fsys is every file operation the replace mechanism makes outside bbolt,
// so a test can number them and stop the process at any one.
type fsys interface {
	// create makes a new file at 0600, refusing an existing one.
	create(path string) (syncWriter, error)
	open(path string) (*os.File, error)
	rename(from, to string) error
	remove(path string) error
	// syncDir makes the entries of dir durable.
	syncDir(dir string) error
	lstat(path string) (fs.FileInfo, error)
	readDir(dir string) ([]fs.DirEntry, error)
	readBounded(ctx context.Context, path string, maxBytes int64) ([]byte, error)
	// writeAtomic writes data at path through a synced temporary renamed
	// over it, at 0600; its directory's entry is the caller's syncDir.
	writeAtomic(ctx context.Context, path string, data []byte) error
	// mkdirPrivate makes the one missing directory level dir at 0700.
	mkdirPrivate(dir string) error
}

// syncWriter is a file being written.
type syncWriter interface {
	io.Writer
	Sync() error
	Close() error
}

// osFS is fsys over the operating system.
type osFS struct{}

var _ fsys = osFS{}

func (osFS) create(path string) (syncWriter, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
}

func (osFS) open(path string) (*os.File, error) { return os.Open(path) }

func (osFS) rename(from, to string) error { return os.Rename(from, to) }

func (osFS) remove(path string) error { return os.Remove(path) }

func (osFS) syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}

func (osFS) lstat(path string) (fs.FileInfo, error) { return os.Lstat(path) }

func (osFS) readDir(dir string) ([]fs.DirEntry, error) { return os.ReadDir(dir) }

func (osFS) readBounded(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	return filesafe.ReadBounded(ctx, path, maxBytes)
}

func (osFS) writeAtomic(ctx context.Context, path string, data []byte) error {
	_, err := filesafe.WriteFile(ctx, path, data, filesafe.WithMode(0o600))
	return err
}

func (osFS) mkdirPrivate(dir string) error {
	_, err := filesafe.EnsurePrivateDir(dir)
	return err
}
