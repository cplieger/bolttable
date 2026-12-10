package bolttable

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/cplieger/go/filesafe"
)

// privateDir is a store's private directory .<base>.bolttable and its
// work/ and copies/ directories, each opened as a root openPrivateDir
// proved. Every operation inside them goes through these roots, so no name
// leaves them.
type privateDir struct {
	root, work, copies *os.Root
}

const (
	workDir   = "work"
	copiesDir = "copies"
)

// privateDirName names the private directory of the store base.
func privateDirName(base string) string { return "." + base + privateDirTail }

// openPrivateDir opens the store base's private directory inside anchor:
// it creates the private directory, its work/ and its copies/ at 0700 or
// keeps existing ones, proves each owner-only, a directory and no symlink,
// and syncs each one's parent, whether or not this call created it, since
// an interrupted open's Mkdir may never have been synced. A refusal is a
// *FileError with FilePrivateDir, and a failed sync one with FileSync.
func openPrivateDir(anchor *os.Root, base string, l *slog.Logger) (*privateDir, error) {
	root, err := provenDir(anchor, privateDirName(base), l)
	if err != nil {
		return nil, err
	}
	p := &privateDir{root: root}
	if err = provenExisting(root, workDir, copiesDir); err == nil {
		p.work, err = provenDir(root, workDir, l)
	}
	if err == nil {
		p.copies, err = provenDir(root, copiesDir, l)
	}
	if err != nil {
		_ = p.close()
		return nil, err
	}
	return p, nil
}

// provenExisting proves each of names that exists inside parent before
// any is created, so a refusal changes nothing.
func provenExisting(parent *os.Root, names ...string) error {
	for _, name := range names {
		if _, err := parent.Lstat(name); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err := filesafe.CheckPrivateDirInRoot(parent, name); err != nil {
			return &FileError{Path: joinRoot(parent, name), Check: FilePrivateDir, Err: err}
		}
	}
	return nil
}

// provenDir creates or keeps the directory name inside parent, proves it,
// syncs parent and answers it opened as a root, proven again through it.
func provenDir(parent *os.Root, name string, l *slog.Logger) (*os.Root, error) {
	path := joinRoot(parent, name)
	if err := parent.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, &FileError{Path: path, Check: FilePrivateDir, Err: err}
	}
	if err := filesafe.CheckPrivateDirInRoot(parent, name); err != nil {
		return nil, &FileError{Path: path, Check: FilePrivateDir, Err: err}
	}
	if err := publicationSync(parent, l); err != nil {
		return nil, err
	}
	root, err := parent.OpenRoot(name)
	if err != nil {
		return nil, &FileError{Path: path, Check: FilePrivateDir, Err: err}
	}
	if err := filesafe.CheckPrivateDirInRoot(root, "."); err != nil {
		_ = root.Close()
		return nil, &FileError{Path: path, Check: FilePrivateDir, Err: err}
	}
	return root, nil
}

// close closes the roots that are open.
func (p *privateDir) close() error {
	var errs []error
	for _, r := range []*os.Root{p.copies, p.work, p.root} {
		if r != nil {
			errs = append(errs, r.Close())
		}
	}
	return errors.Join(errs...)
}

// removeWorkEntry removes one entry of work/ with everything under it, a
// symlink as a link; tests replace it.
var removeWorkEntry = func(work *os.Root, name string) error { return work.RemoveAll(name) }

// clean is a writable open's clean-up, run under the lease: it empties
// work/, keeping work/ itself, and removes filesafe's temporaries at the
// top of the private directory and of copies/, by name and with no age
// gate, since everything that writes there holds the lease. A matching
// entry that is not a regular file stays and is logged. Nothing else is
// touched. A failure is a *FileError with FileCleanup.
func (p *privateDir) clean(l *slog.Logger) error {
	entries, err := readDir(p.work)
	if err != nil {
		return &FileError{Path: p.work.Name(), Check: FileCleanup, Err: err}
	}
	for _, e := range entries {
		if err := removeWorkEntry(p.work, e.Name()); err != nil {
			return &FileError{Path: joinRoot(p.work, e.Name()), Check: FileCleanup, Err: err}
		}
	}
	for _, dir := range []*os.Root{p.root, p.copies} {
		if err := removeTemps(dir, l); err != nil {
			return err
		}
	}
	return nil
}

// removeTemps removes the regular filesafe temporaries at dir's top.
func removeTemps(dir *os.Root, l *slog.Logger) error {
	entries, err := readDir(dir)
	if err != nil {
		return &FileError{Path: dir.Name(), Check: FileCleanup, Err: err}
	}
	for _, e := range entries {
		if !filesafe.IsPackageTemp(e.Name()) {
			continue
		}
		if !e.Type().IsRegular() {
			eventEntryLeft.log(l, entryKind(e.Type()))
			continue
		}
		if err := filesafe.RemoveFileInRoot(dir, e.Name()); err != nil {
			return &FileError{Path: joinRoot(dir, e.Name()), Check: FileCleanup, Err: err}
		}
	}
	return nil
}

func readDir(dir *os.Root) ([]fs.DirEntry, error) {
	f, err := dir.Open(".")
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return f.ReadDir(-1)
}

// entryKind is the kind word a left entry's line carries in place of its
// name.
func entryKind(m fs.FileMode) string {
	switch {
	case m.IsDir():
		return "directory"
	case m&fs.ModeSymlink != 0:
		return "symlink"
	case m&fs.ModeNamedPipe != 0:
		return "fifo"
	case m&fs.ModeSocket != 0:
		return "socket"
	case m&fs.ModeDevice != 0:
		return "device"
	}
	return "other"
}

// freshWorkName answers a fresh work/ name, kind-<n> with n 16 lowercase
// hex digits from crypto/rand, so the writers that share work/ draw names
// that never meet.
func freshWorkName(kind string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return kind + "-" + hex.EncodeToString(b[:])
}

// publishHook, when set by a test, runs just before a new name is linked.
var publishHook func(to string)

// publishNew publishes a synced work/ file under a new name: it links
// from to to, both names inside root, which never replaces an existing
// name, syncs dir, the destination's directory, then unlinks the work/
// name. A name that exists answers a *FileError with FileData wrapping
// fs.ErrExist and leaves it untouched; after a failed sync or unlink the
// work/ name stays for the next writable open's clean-up.
func publishNew(root *os.Root, from, to string, dir, work *os.Root, l *slog.Logger) error {
	if err := linkNew(root, from, to, dir, l); err != nil {
		return err
	}
	return unlinkWork(root, from, work)
}

// linkNew is publishNew's link and sync.
func linkNew(root *os.Root, from, to string, dir *os.Root, l *slog.Logger) error {
	if publishHook != nil {
		publishHook(to)
	}
	if err := root.Link(from, to); err != nil {
		return &FileError{Path: joinRoot(root, to), Check: FileData, Err: err}
	}
	return publicationSync(dir, l)
}

// unlinkWork is publishNew's unlink of the published work/ name from.
func unlinkWork(root *os.Root, from string, work *os.Root) error {
	if err := work.Remove(filepath.Base(from)); err != nil {
		return &FileError{Path: joinRoot(root, from), Check: FileCleanup, Err: err}
	}
	return nil
}

// publishReplace renames from, a synced work/ file, over to inside
// anchor, syncs the parent, the barrier, then work/ best-effort. A failed
// rename is a *FileError with FileReplace; a failed parent sync answers
// its *FileError with the new file standing at to; a failed work/ sync is
// logged and refuses nothing.
func publishReplace(anchor *os.Root, from, to string, work *os.Root, l *slog.Logger) error {
	if err := anchor.Rename(from, to); err != nil {
		return &FileError{Path: joinRoot(anchor, to), Check: FileReplace, Err: err}
	}
	if err := publicationSync(anchor, l); err != nil {
		return err
	}
	if err := publicationSync(work, l); err != nil {
		eventWorkSyncFailed.log(l, errorType(err))
	}
	return nil
}
