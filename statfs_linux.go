package bolttable

import (
	"fmt"
	"math"
	"os"

	"golang.org/x/sys/unix"
)

// freeSpace is the module's one free-space call: the bytes available to
// the process on dir's filesystem, statfs Bavail times the block size.
// Tests replace it.
var freeSpace = func(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("bolttable: read the free space of %s: %w", dir, err)
	}
	return availableBytes(&st), nil
}

// availableBytes is st's Bavail times its block size, saturated at the
// largest int64.
func availableBytes(st *unix.Statfs_t) int64 {
	if st.Bsize <= 0 || st.Bavail > uint64(math.MaxInt64/st.Bsize) { //nolint:gosec // Bsize is positive here
		return math.MaxInt64
	}
	return int64(st.Bavail) * st.Bsize //nolint:gosec // Bavail is at most MaxInt64/Bsize here
}

// fstatfs is the free-space call's descriptor form; tests replace it.
var fstatfs = unix.Fstatfs

// zfsSuperMagic is ZFS's statfs type, which x/sys/unix does not name.
const zfsSuperMagic = 0x2fc12fc1

// filesystemTypes maps a statfs type to its name and whether that
// filesystem enforces POSIX owners and modes.
// unmappedFilesystem is Filesystem.Type for a type filesystemTypes lacks.
const unmappedFilesystem = "unknown"

var filesystemTypes = map[uint32]struct {
	name     string
	enforced bool
}{
	unix.EXT4_SUPER_MAGIC:  {"ext4", true}, // ext2 and ext3 share the magic
	unix.XFS_SUPER_MAGIC:   {"xfs", true},
	unix.BTRFS_SUPER_MAGIC: {"btrfs", true},
	zfsSuperMagic:          {"zfs", true},
	unix.F2FS_SUPER_MAGIC:  {"f2fs", true},
	unix.TMPFS_MAGIC:       {"tmpfs", true},
	unix.NFS_SUPER_MAGIC:   {"nfs", false},
	unix.SMB_SUPER_MAGIC:   {"smb", false},
	unix.SMB2_SUPER_MAGIC:  {"smb", false},
	unix.CIFS_SUPER_MAGIC:  {"cifs", false},
	unix.FUSE_SUPER_MAGIC:  {"fuse", false},
}

// readFilesystem is FilesystemAt's fstatfs of the directory d.
func readFilesystem(d *os.File) (Filesystem, error) {
	var st unix.Statfs_t
	if err := fstatfs(int(d.Fd()), &st); err != nil {
		return Filesystem{}, fmt.Errorf("bolttable: read the filesystem of %s: %w", d.Name(), err)
	}
	fs := Filesystem{Free: availableBytes(&st), Type: unmappedFilesystem}
	if t, ok := filesystemTypes[uint32(st.Type)]; ok { //nolint:gosec // the type is a 32-bit magic number
		fs.Type, fs.Enforced = t.name, t.enforced
	}
	return fs, nil
}
