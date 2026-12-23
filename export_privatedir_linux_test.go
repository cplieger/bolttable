package bolttable

import (
	"context"
	"log/slog"
	"os"
	"sync"

	"github.com/cplieger/go/filesafe"
)

type PrivateDir struct {
	Root, Work, Copies *os.Root
	p                  *privateDir
}

// OpenPrivateDir opens or creates the private directory for base under
// anchor. The caller must close the returned handle.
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

var openedDirs sync.Map

func dirOf(r *os.Root) dirRoot {
	if d, ok := openedDirs.Load(r); ok {
		return d.(dirRoot)
	}
	return dataDir(r)
}

// Clean runs cleanup directly on the open roots, even if an install mark
// stands.
func (d *PrivateDir) Clean(l *slog.Logger) error { return d.p.clean(l) }

func (d *PrivateDir) Close() error { return d.p.close() }

var PrivateDirName = privateDirName

var FreshWorkName = freshWorkName

// See publishNew for the staging and directory-sync requirements.
func PublishNew(root *os.Root, from, to string, dir, work *os.Root, l *slog.Logger) error {
	return publishNew(dirOf(root), from, to, dirOf(dir), dirOf(work), l)
}

func PublishReplace(anchor *os.Root, from, to string, work *os.Root, l *slog.Logger) error {
	return publishReplace(dirOf(anchor), from, to, dirOf(work), l)
}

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

func SetEnsurePrivateDir(f func(*os.Root, string, ...filesafe.PrivateDirOption) (filesafe.PrivateDirResult, error)) (restore func()) {
	prev := ensurePrivateDir
	ensurePrivateDir = f
	return func() { ensurePrivateDir = prev }
}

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
