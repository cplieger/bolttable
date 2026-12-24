package bolttable

import (
	"os"
)

// PrivateDir is an open private directory's three roots.
type PrivateDir struct {
	Root, Work, Copies *os.Root
	p                  *privateDir
}

// OpenPrivateDir opens the store base's private directory inside anchor.
func OpenPrivateDir(anchor *os.Root, base string) (*PrivateDir, error) {
	p, err := openPrivateDir(anchor, base)
	if err != nil {
		return nil, err
	}
	return &PrivateDir{Root: p.root.Root, Work: p.work.Root, Copies: p.copies.Root, p: p}, nil
}

// Clean runs a writable open's clean-up.
func (d *PrivateDir) Clean() error { return d.p.clean() }

// Close closes the three roots.
func (d *PrivateDir) Close() error { return d.p.close() }

// PrivateDirName names the private directory of the store base.
var PrivateDirName = privateDirName

// FreshWorkName answers a fresh work/ name of kind.
var FreshWorkName = freshWorkName

// SetPublishHook calls f with each new name just before it is linked.
func SetPublishHook(f func(to string)) (restore func()) {
	prev := publishHook
	publishHook = f
	return func() { publishHook = prev }
}

// OpenDataFile opens the data file name in dir for reading and writing.
func OpenDataFile(dir *os.Root, name string) (*os.File, error) {
	return openDataFile(dir, name, os.O_RDWR, openLogger(nil, ""))
}

// SetRemoveWorkEntry makes the clean-up's removal of each work/ entry call
// f until restore is called.
func SetRemoveWorkEntry(f func(name string) error) (restore func()) {
	prev := removeWorkEntry
	removeWorkEntry = func(_ *os.Root, name string) error { return f(name) }
	return func() { removeWorkEntry = prev }
}
