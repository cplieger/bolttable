package bolttable

import (
	"fmt"
	"os"
	"path/filepath"
)

// DiskFree answers the bytes available to the process in the data file's
// filesystem: statfs Bavail times the block size, from the free-space call
// that the copy routine's preflight and *SpaceError use, or Faults.Free's
// answer when it is set. It takes no transaction and waits for nothing.
// After Close it answers ErrClosed.
func (db *DB) DiskFree() (int64, error) {
	if db.pin.isReleased() || db.shut() {
		return 0, closedError(db.name)
	}
	return db.diskFree()
}

// diskFree asks the free-space call, or Faults.Free, for the directory of
// db's data file.
func (db *DB) diskFree() (int64, error) {
	dir := filepath.Dir(db.data.path)
	if db.ws.faults.Free == nil {
		return freeSpace(dir)
	}
	n, err := db.ws.faults.Free(dir)
	if err != nil {
		return 0, fmt.Errorf("bolttable: read the free space of %s: %w", dir, err)
	}
	return n, nil
}

// DiskFree is DB.DiskFree on the read-only open's data file.
func (db *ReadDB) DiskFree() (int64, error) {
	if db.shut() {
		return 0, closedError(db.name)
	}
	return freeSpace(filepath.Dir(db.data.path))
}

// DiskFree is DB.DiskFree on the current open, read without admission, so
// a Reopen or Close draining it does not refuse it. While there is no
// open it answers the handle's *ClosedError, which matches ErrClosed
// only; the cause is in Err.
func (l *Live) DiskFree() (int64, error) {
	l.mu.Lock()
	db := l.open
	l.mu.Unlock()
	if db == nil {
		return 0, closedError(l.opts.Name)
	}
	return db.diskFree()
}

// shut reports whether the handle refuses its calls: closing or closed.
func (h *handle) shut() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.draining || h.closed
}

// Filesystem is what FilesystemAt reads of a directory's filesystem.
type Filesystem struct {
	Type     string // the filesystem's type name; "unknown" when unmapped
	Free     int64  // bytes available to the process, as DiskFree reads them
	Enforced bool   // Type is a local filesystem that enforces POSIX owners and modes: ext4 (the one name for ext2 to ext4), xfs, btrfs, zfs, f2fs or tmpfs; never nfs, smb, cifs, fuse or unknown
}

// FilesystemAt reads the filesystem holding d, a directory the caller
// opened (O_DIRECTORY|O_NOFOLLOW), through fstatfs on its descriptor, never
// by a path lookup. It belongs to no open, so Faults.Free does not answer
// it. snapshot's ExportTo reads its export folder's free space with it on
// every run, and CheckExportDir the folder's filesystem type, a warning
// when Enforced is false, never a refusal.
func FilesystemAt(d *os.File) (Filesystem, error) {
	if d == nil {
		return Filesystem{}, fmt.Errorf("%w: FilesystemAt of a nil directory", ErrMisuse)
	}
	fi, err := d.Stat()
	if err != nil {
		return Filesystem{}, fmt.Errorf("bolttable: read the filesystem of %s: %w", d.Name(), err)
	}
	if !fi.IsDir() {
		return Filesystem{}, fmt.Errorf("%w: FilesystemAt of %s, which is not a directory", ErrMisuse, d.Name())
	}
	return readFilesystem(d)
}
