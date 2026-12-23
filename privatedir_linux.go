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

// Recovery may leave work or copies unset.
type privateDir struct {
	reach              *filesafe.Reach
	root, work, copies dirRoot
}

const (
	workDir   = "work"
	copiesDir = "copies"
)

func privateDirName(base string) string { return "." + base + privateDirTail }

func openPrivateDir(anchor *os.Root, base string, l *slog.Logger) (*privateDir, error) {
	root, reach, err := provenDir(dataDir(anchor), privateDirName(base), l)
	if err != nil {
		return nil, err
	}
	p := &privateDir{root: root, reach: reach}
	// Check both children before creating either so a failed check leaves
	// both names untouched.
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

var ensurePrivateDir = filesafe.EnsurePrivateDirInRoot

// quiet takes filesafe's reach warning, since openProven reports it.
var quiet = slog.New(slog.DiscardHandler)

// filesafe's ensure syncs the parent even on reuse so a retry can persist
// an interrupted mkdir.
// https://pkg.go.dev/github.com/cplieger/go/filesafe@v1.3.0-dev.16#EnsurePrivateDirInRoot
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

var dirOpenHook func(path string)

// Reject a symlink at Lstat and compare the opened directory's identity
// with that snapshot because the name can change between the calls.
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

// Recheck ownership on the opened root because matching directory
// identities do not establish current ownership.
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

func (p *privateDir) close() error {
	var errs []error
	for _, r := range []dirRoot{p.copies, p.work, p.root} {
		if r.Root != nil {
			errs = append(errs, r.Close())
		}
	}
	return errors.Join(errs...)
}

// Use os.Root.RemoveAll so work symlinks are unlinked in place (unlinkat(2)).
var removeWorkEntry = func(work *os.Root, name string) error { return work.RemoveAll(name) }

// Run clean under the lease. Store writers hold the same lease, so cleanup
// can remove work entries and package temporaries regardless of age.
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
			// Log the kind to keep the entry's name out of the warning.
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

// Random suffixes reduce collisions among writers sharing work/.
func freshWorkName(kind string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return kind + "-" + hex.EncodeToString(b[:])
}

var publishHook func(to string)

// from and to are relative to root. from must name a synced direct
// child of work because unlink uses only its basename.
// dir must be the parent of to so publicationSync can persist the
// new link before unlinking from. An existing destination stays
// intact. A sync failure leaves from for cleanup.
func publishNew(root dirRoot, from, to string, dir, work dirRoot, l *slog.Logger) error {
	if err := linkNew(root, from, to, dir, l); err != nil {
		return err
	}
	return unlinkWork(root, from, work)
}

func linkNew(root dirRoot, from, to string, dir dirRoot, l *slog.Logger) error {
	if publishHook != nil {
		publishHook(to)
	}
	if err := root.Link(from, to); err != nil {
		return fileError(FileData, root.published(to), err)
	}
	return publicationSync(dir, l)
}

// Leave FileError.Path empty on data-file link errors. The caller named it.
func (d dirRoot) published(to string) string {
	if d.rel == "" {
		return ""
	}
	return d.path(to)
}

func unlinkWork(root dirRoot, from string, work dirRoot) error {
	if err := work.Remove(filepath.Base(from)); err != nil {
		return fileError(FileCleanup, root.path(from), err)
	}
	return nil
}

// publishReplace requires a synced work file. Sync the anchor first to
// make the replacement name durable. If that sync fails, to already
// names the replacement. A failed work sync only logs a warning.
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
