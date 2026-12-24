package bolttable

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// privateDir holds a store's private directory .<base>.bolttable and its
// work/ and copies/ as opened roots, so no name leaves them.
type privateDir struct{ root, work, copies dirRoot }

const (
	workDir   = "work"
	copiesDir = "copies"
)

// privateDirName names the private directory of the store base.
func privateDirName(base string) string { return "." + base + privateDirTail }

// openPrivateDir opens the store base's private directory inside anchor, with
// its work/ and its copies/, each made for its owner alone when it is missing.
func openPrivateDir(anchor *os.Root, base string) (*privateDir, error) {
	root, err := dataDir(anchor).folder(privateDirName(base))
	if err != nil {
		return nil, err
	}
	p := &privateDir{root: root}
	if p.work, err = root.folder(workDir); err == nil {
		p.copies, err = root.folder(copiesDir)
	}
	if err != nil {
		_ = p.close()
		return nil, err
	}
	return p, nil
}

// folder opens the directory name of d, made at 0700 when it is missing, and
// syncs d, also when it was there: whoever made it may not have come to that.
func (d dirRoot) folder(name string) (dirRoot, error) {
	if err := d.Mkdir(name, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		if _, serr := d.Lstat(name); serr != nil { // some network disks answer "read-only" for one that is there
			return dirRoot{}, fileError(filePrivateDir, d.path(name), err)
		}
	}
	sub, err := d.existing(name)
	if err != nil {
		return dirRoot{}, err
	}
	if err := syncDir(d); err != nil {
		_ = sub.Close()
		return dirRoot{}, err
	}
	return sub, nil
}

// existing opens the directory name of d, which is no link.
func (d dirRoot) existing(name string) (dirRoot, error) {
	fi, err := d.Lstat(name)
	switch {
	case err != nil:
	case fi.Mode()&fs.ModeSymlink != 0:
		err = errLink
	case !fi.IsDir():
		err = errNotFolder
	}
	var root *os.Root
	if err == nil {
		root, err = d.OpenRoot(name)
	}
	if err != nil {
		return dirRoot{}, fileError(filePrivateDir, d.path(name), err)
	}
	return dirRoot{Root: root}, nil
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
// work/, keeping work/ itself. A failure is a *FileError with fileCleanup.
func (p *privateDir) clean() error {
	entries, err := readDir(p.work.Root)
	if err != nil {
		return fileError(fileCleanup, p.work.path("."), err)
	}
	for _, e := range entries {
		if err := removeWorkEntry(p.work.Root, e.Name()); err != nil {
			return fileError(fileCleanup, p.work.path(e.Name()), err)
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

// linkNew links the synced work/ file from under the new name to, both
// inside root, which never replaces an existing name, and syncs dir, the
// destination's directory. A name that exists answers a *FileError with
// fileData wrapping fs.ErrExist and leaves it untouched.
func linkNew(root dirRoot, from, to string, dir dirRoot) error {
	if publishHook != nil {
		publishHook(to)
	}
	if err := root.Link(from, to); err != nil {
		return fileError(fileData, root.path(to), reasonOf(err))
	}
	return syncDir(dir)
}

// unlinkWork removes the work/ name from of a file linkNew published. One
// that stays goes with the next writable open's clean-up.
func unlinkWork(root dirRoot, from string, work dirRoot) error {
	if err := work.Remove(filepath.Base(from)); err != nil {
		return fileError(fileCleanup, root.path(from), err)
	}
	return nil
}

// publishReplace renames from, a synced work/ file, over to inside
// anchor and syncs the parent, the barrier. A failed rename is a *FileError
// with fileReplace; a failed parent sync answers its *FileError with the new
// file standing at to.
func publishReplace(anchor dirRoot, from, to string) error {
	if err := anchor.Rename(from, to); err != nil {
		return fileError(fileReplace, anchor.path(to), reasonOf(err))
	}
	return syncDir(anchor)
}

// reasonOf is the reason alone of a failed link or rename, which names both
// files relative to a directory.
func reasonOf(err error) error {
	if le, ok := errors.AsType[*os.LinkError](err); ok {
		return le.Err
	}
	return err
}
