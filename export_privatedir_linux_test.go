package bolttable

import (
	"log/slog"
	"os"
)

// PrivateDir is an open private directory's three roots.
type PrivateDir struct {
	Root, Work, Copies *os.Root
	p                  *privateDir
}

// OpenPrivateDir opens the store base's private directory inside anchor.
func OpenPrivateDir(anchor *os.Root, base string, l *slog.Logger) (*PrivateDir, error) {
	p, err := openPrivateDir(anchor, base, l)
	if err != nil {
		return nil, err
	}
	return &PrivateDir{Root: p.root, Work: p.work, Copies: p.copies, p: p}, nil
}

// Clean runs a writable open's clean-up.
func (d *PrivateDir) Clean(l *slog.Logger) error { return d.p.clean(l) }

// Close closes the three roots.
func (d *PrivateDir) Close() error { return d.p.close() }

// PrivateDirName names the private directory of the store base.
var PrivateDirName = privateDirName

// FreshWorkName answers a fresh work/ name of kind.
var FreshWorkName = freshWorkName

// PublishNew publishes from (a work/ name under root) at to, syncing dir.
var PublishNew = publishNew

// PublishReplace renames from over to in anchor, syncing anchor and work.
var PublishReplace = publishReplace

// SetPublishHook calls f with each new name just before it is linked.
func SetPublishHook(f func(to string)) (restore func()) {
	prev := publishHook
	publishHook = f
	return func() { publishHook = prev }
}

// OpenDataFile opens the data file name in dir for reading and writing.
func OpenDataFile(dir *os.Root, name string) (*os.File, error) {
	return openDataFile(dir, name, os.O_RDWR)
}

// SetRemoveWorkEntry makes the clean-up's removal of each work/ entry call
// f until restore is called.
func SetRemoveWorkEntry(f func(name string) error) (restore func()) {
	prev := removeWorkEntry
	removeWorkEntry = func(_ *os.Root, name string) error { return f(name) }
	return func() { removeWorkEntry = prev }
}
