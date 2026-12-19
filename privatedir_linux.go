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

// privateDir holds a store's private directory .<base>.bolttable and its
// work/ and copies/ as opened roots, so no name leaves them; a recovery
// call can leave either child unset.
type privateDir struct {
	reach              *filesafe.Reach
	root, work, copies dirRoot
}

const (
	workDir   = "work"
	copiesDir = "copies"
)

// privateDirName names the private directory of the store base.
func privateDirName(base string) string { return "." + base + privateDirTail }

// openPrivateDir opens the store base's private directory inside anchor:
// it creates the private directory, its work/ and its copies/ owner-only
// or keeps existing ones, proves each a directory, no symlink and owned by
// the effective uid, and syncs each one's parent, whether or not this call
// created it, since an interrupted open's Mkdir may never have been synced.
// Who else can reach one is logged as a warning through l, never refused.
// A refusal is a *FileError with FilePrivateDir, and a failed sync one
// with FileSync.
func openPrivateDir(anchor *os.Root, base string, l *slog.Logger) (*privateDir, error) {
	root, reach, err := provenDir(dataDir(anchor), privateDirName(base), l)
	if err != nil {
		return nil, err
	}
	p := &privateDir{root: root, reach: reach}
	if err = provenExisting(root, workDir, copiesDir); err == nil {
		p.work, _, err = provenDir(root, workDir, l)
	}
	if err == nil {
		p.copies, _, err = provenDir(root, copiesDir, l)
	}
	if err != nil {
		_ = p.close()
		return nil, err
	}
	return p, nil
}

// provenExisting proves each of names that exists inside parent before
// any is created, so a refusal changes nothing.
func provenExisting(parent dirRoot, names ...string) error {
	for _, name := range names {
		if _, err := provenIfPresent(parent, name); err != nil {
			return err
		}
	}
	return nil
}

// provenIfPresent proves parent's directory name unless its first lookup
// finds it absent: a name gone after that lookup is a refusal.
func provenIfPresent(parent dirRoot, name string) (present bool, err error) {
	if _, err := parent.Lstat(name); errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if _, err := filesafe.CheckDataDirInRoot(parent.Root, name); err != nil {
		return true, fileError(FilePrivateDir, parent.path(name), err)
	}
	return true, nil
}

// ensurePrivateDir is filesafe.EnsurePrivateDirInRoot; tests replace it.
var ensurePrivateDir = filesafe.EnsurePrivateDirInRoot

// quiet takes filesafe's reach warning, since openProven reports it.
var quiet = slog.New(slog.DiscardHandler)

// provenDir creates or keeps the directory name inside parent, which
// filesafe proves and syncs parent for, and answers it opened through
// openProven.
func provenDir(parent dirRoot, name string, l *slog.Logger) (dirRoot, *filesafe.Reach, error) {
	res, err := ensurePrivateDir(parent.Root, name, filesafe.WithLogger(quiet))
	if err != nil {
		if errors.Is(err, filesafe.ErrParentNotSynced) {
			return dirRoot{}, nil, fileError(FileSync, parent.rel, err)
		}
		return dirRoot{}, nil, fileError(FilePrivateDir, parent.path(name), err)
	}
	return openProven(parent, name, l, res.Reach)
}

// dirOpenHook, when set by a test, runs with the path of each proven
// directory just before it is opened.
var dirOpenHook func(path string)

// openProven opens parent's directory name, which the caller proved by
// name, refusing a symlink there, and proves it again through the opened
// root, since the name can change in between. Who else can reach it, as
// that proof reads it, is logged through l, never refused, and answered;
// a create whose reach was unproven stays unproven when the proof finds
// none.
func openProven(parent dirRoot, name string, l *slog.Logger, created *filesafe.Reach) (dirRoot, *filesafe.Reach, error) {
	path := parent.path(name)
	seen, err := parent.Lstat(name)
	if err == nil && seen.Mode()&fs.ModeSymlink != 0 {
		err = filesafe.ErrSymlinkTarget
	}
	if err != nil {
		return dirRoot{}, nil, fileError(FilePrivateDir, path, err)
	}
	if dirOpenHook != nil {
		dirOpenHook(path)
	}
	root, err := parent.openRoot(name)
	if err != nil {
		return dirRoot{}, nil, fileError(FilePrivateDir, path, err)
	}
	reach, err := provenRoot(root, seen)
	if err != nil {
		_ = root.Close()
		return dirRoot{}, nil, fileError(FilePrivateDir, path, err)
	}
	// No later check can tell whether the create stored the mode it asked for.
	if reach == nil && created != nil && created.Kind == filesafe.ReachUnproven {
		reach = created
	}
	return root, logReach(l, dirFile(name), reach), nil
}

func provenRoot(root dirRoot, seen fs.FileInfo) (*filesafe.Reach, error) {
	opened, err := root.Stat(".")
	if err != nil {
		return nil, err
	}
	if !os.SameFile(seen, opened) {
		return nil, filesafe.ErrRaced
	}
	return filesafe.CheckDataDirInRoot(root.Root, ".")
}

func dirFile(name string) string {
	if name == workDir || name == copiesDir {
		return name
	}
	return "private_dir"
}

// close closes the roots that are open.
func (p *privateDir) close() error {
	var errs []error
	for _, r := range []dirRoot{p.copies, p.work, p.root} {
		if r.Root != nil {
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
	if p.work.Root != nil {
		entries, err := readDir(p.work.Root)
		if err != nil {
			return fileError(FileCleanup, p.work.rel, err)
		}
		for _, e := range entries {
			if err := removeWorkEntry(p.work.Root, e.Name()); err != nil {
				return fileError(FileCleanup, p.work.path(e.Name()), err)
			}
		}
	}
	for _, dir := range []dirRoot{p.root, p.copies} {
		if dir.Root == nil {
			continue
		}
		if err := removeTemps(dir, l); err != nil {
			return err
		}
	}
	return nil
}

// removeTemps removes the regular filesafe temporaries at dir's top.
func removeTemps(dir dirRoot, l *slog.Logger) error {
	entries, err := readDir(dir.Root)
	if err != nil {
		return fileError(FileCleanup, dir.rel, err)
	}
	for _, e := range entries {
		if !filesafe.IsPackageTemp(e.Name()) {
			continue
		}
		if !e.Type().IsRegular() {
			eventEntryLeft.log(l, entryKind(e.Type()))
			continue
		}
		if err := filesafe.RemoveFileInRoot(dir.Root, e.Name()); err != nil {
			return fileError(FileCleanup, dir.path(e.Name()), err)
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
func publishNew(root dirRoot, from, to string, dir, work dirRoot, l *slog.Logger) error {
	if err := linkNew(root, from, to, dir, l); err != nil {
		return err
	}
	return unlinkWork(root, from, work)
}

// linkNew is publishNew's link and sync.
func linkNew(root dirRoot, from, to string, dir dirRoot, l *slog.Logger) error {
	if publishHook != nil {
		publishHook(to)
	}
	if err := root.Link(from, to); err != nil {
		return fileError(FileData, root.published(to), err)
	}
	return publicationSync(dir, l)
}

// published is the path a *FileError names for the name to that d
// publishes: none in the data file's directory, whose one published name
// is the data file.
func (d dirRoot) published(to string) string {
	if d.rel == "" {
		return ""
	}
	return d.path(to)
}

// unlinkWork is publishNew's unlink of the published work/ name from.
func unlinkWork(root dirRoot, from string, work dirRoot) error {
	if err := work.Remove(filepath.Base(from)); err != nil {
		return fileError(FileCleanup, root.path(from), err)
	}
	return nil
}

// publishReplace renames from, a synced work/ file, over to inside
// anchor, syncs the parent, the barrier, then work/ best-effort. A failed
// rename is a *FileError with FileReplace; a failed parent sync answers
// its *FileError with the new file standing at to; a failed work/ sync is
// logged and refuses nothing.
func publishReplace(anchor dirRoot, from, to string, work dirRoot, l *slog.Logger) error {
	if err := anchor.Rename(from, to); err != nil {
		return fileError(FileReplace, "", err)
	}
	if err := publicationSync(anchor, l); err != nil {
		return err
	}
	if err := publicationSync(work, l); err != nil {
		eventWorkSyncFailed.log(l, errorType(err))
	}
	return nil
}
