package bolttable

import (
	"io"
)

// SetHostLittleEndian makes the entry points see a host of the given byte
// order until restore is called.
func SetHostLittleEndian(little bool) (restore func()) {
	prev := hostLittleEndian
	hostLittleEndian = func() bool { return little }
	return func() { hostLittleEndian = prev }
}

// SetSyncDir runs f before every directory sync until restore is called; f
// gets the directory's absolute path, and its error replaces the sync's
// answer.
func SetSyncDir(f func(dir string) error) (restore func()) {
	prev := syncDir
	syncDir = func(dir dirRoot) error {
		if err := f(dir.Name()); err != nil {
			return fileError(FileSync, dir.path("."), err)
		}
		return prev(dir)
	}
	return func() { syncDir = prev }
}

// CheckPages runs page validation and the reachable-page walk over the size
// bytes of r, answering the chosen meta's high-water mark.
func CheckPages(r io.ReaderAt, size int64) (highWater uint64, err error) {
	c, err := checkPages(r, size)
	if err != nil {
		return 0, err
	}
	return c.meta.pgid, nil
}

// Disorder reports whether keys of r are out of order.
func Disorder(r io.ReaderAt, size int64) (bool, error) {
	c, err := checkPages(r, size)
	if err != nil {
		return false, err
	}
	return c.disorder, nil
}

// ReadLayout validates r's pages and reads the layout key through them.
func ReadLayout(r io.ReaderAt, size int64) ([]byte, bool, error) {
	c, err := checkPages(r, size)
	if err != nil {
		return nil, false, err
	}
	return c.layout()
}

// LibraryBucket, FingerprintKeyName and LayoutKeyName name the library
// bucket and two of its records.
var LibraryBucket, FingerprintKeyName, LayoutKeyName = libraryBucket, fpKeyName, layoutKeyName

// DescriptorMembers answers each member's path of d with its kind.
func DescriptorMembers(d Descriptor) map[string]string { return d.members }
