package bolttable

import (
	"context"
	"log/slog"
	"os"
	"sync"

	"github.com/cplieger/go/filesafe"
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
	for _, d := range []dirRoot{p.root, p.work, p.copies} {
		openedDirs.Store(d.Root, d)
	}
	return &PrivateDir{Root: p.root.Root, Work: p.work.Root, Copies: p.copies.Root, p: p}, nil
}

// openedDirs maps each root OpenPrivateDir opened to its dirRoot.
var openedDirs sync.Map

// dirOf answers r as the dirRoot OpenPrivateDir opened, or as the data
// file's directory.
func dirOf(r *os.Root) dirRoot {
	if d, ok := openedDirs.Load(r); ok {
		return d.(dirRoot)
	}
	return dataDir(r)
}

// Clean runs a writable open's clean-up.
func (d *PrivateDir) Clean(l *slog.Logger) error { return d.p.clean(l) }

// Close closes the three roots.
func (d *PrivateDir) Close() error { return d.p.close() }

// PrivateDirName names the private directory of the store base.
var PrivateDirName = privateDirName

// FreshWorkName answers a fresh work/ name of kind.
var FreshWorkName = freshWorkName

// PublishNew links from (a work/ name under root) at to, syncing dir, and
// unlinks the work/ name, as an open does with a new store.
func PublishNew(root *os.Root, from, to string, dir, work *os.Root, l *slog.Logger) error {
	if err := linkNew(dirOf(root), from, to, dirOf(dir), l); err != nil {
		return err
	}
	return unlinkWork(dirOf(root), from, dirOf(work))
}

// PublishReplace renames from over to in anchor, syncing anchor and work.
func PublishReplace(anchor *os.Root, from, to string, work *os.Root, l *slog.Logger) error {
	return publishReplace(dirOf(anchor), from, to, dirOf(work), l)
}

// LeaseError is the lease error an open taken with a live context answers
// for err.
func LeaseError(err error) error { return leaseError(context.Background(), "app.db.lock", err) }

// SetPublishHook calls f with each new name just before it is linked.
func SetPublishHook(f func(to string)) (restore func()) {
	prev := publishHook
	publishHook = f
	return func() { publishHook = prev }
}

// SetDirOpenHook calls f with the path of each proven directory, relative
// to the data file's directory, just before it is opened.
func SetDirOpenHook(f func(path string)) (restore func()) {
	prev := dirOpenHook
	dirOpenHook = f
	return func() { dirOpenHook = prev }
}

// SetEnsurePrivateDir replaces the private directory ensure with f, until
// restore.
func SetEnsurePrivateDir(f func(*os.Root, string, ...filesafe.PrivateDirOption) (filesafe.PrivateDirResult, error)) (restore func()) {
	prev := ensurePrivateDir
	ensurePrivateDir = f
	return func() { ensurePrivateDir = prev }
}

// OpenDataFile opens the data file name in dir for reading and writing.
func OpenDataFile(dir *os.Root, name string) (*os.File, error) {
	f, _, err := openDataFile(dir, name, os.O_RDWR, openLogger(nil, ""))
	return f, err
}

// SetRemoveWorkEntry makes the clean-up's removal of each work/ entry call
// f until restore is called.
func SetRemoveWorkEntry(f func(name string) error) (restore func()) {
	prev := removeWorkEntry
	removeWorkEntry = func(_ *os.Root, name string) error { return f(name) }
	return func() { removeWorkEntry = prev }
}
