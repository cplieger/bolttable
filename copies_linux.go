package bolttable

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/ownedfile"
	"github.com/cplieger/go/filesafe"
	"go.etcd.io/bbolt"
)

// installMark is the install mark's name in the private directory.
const installMark = "install.mark"

// workFileName matches a base name WorkFile gives.
var workFileName = regexp.MustCompile(`^[a-z]{1,16}-[0-9a-f]{16}$`)

// private runs fn under the Lock's mutex, while the lease is held, over
// the path's private directory, created or proven as a writable open
// does. The mutex keeps Release and an adopting open out until fn returns.
func (l *Lock) private(fn func(p *privateDir, lg *slog.Logger) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released || l.anchor == nil {
		return fmt.Errorf("%w: the Lock is released", ErrMisuse)
	}
	lg := openLogger(nil, "")
	p, err := openPrivateDir(l.anchor, filepath.Base(l.path), lg)
	if err != nil {
		return err
	}
	err = fn(p, lg)
	if cerr := p.close(); err == nil && cerr != nil {
		err = &FileError{Path: p.root.Name(), Check: FilePrivateDir, Err: cerr}
	}
	return err
}

func (l *Lock) workFile(kind string) (name string, err error) {
	err = l.private(func(p *privateDir, _ *slog.Logger) error {
		name = joinRoot(p.work, freshWorkName(kind))
		return nil
	})
	return name, err
}

func (l *Lock) install(base string) error {
	return l.private(func(p *privateDir, lg *slog.Logger) error {
		if l.adopted {
			return fmt.Errorf("%w: a DB of the path runs under the Lock", ErrMisuse)
		}
		if !workFileName.MatchString(base) {
			return fmt.Errorf("%w: Install takes the base name of a path WorkFile gave", ErrMisuse)
		}
		fi, err := p.work.Lstat(base)
		if err != nil {
			return &FileError{Path: joinRoot(p.work, base), Check: FileReplace, Err: err}
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("%w: Install's name is no regular file in work/", ErrMisuse)
		}
		from := filepath.Join(privateDirName(filepath.Base(l.path)), workDir, base)
		return publishReplace(l.anchor, from, filepath.Base(l.path), p.work, lg)
	})
}

func (l *Lock) markInstall(record []byte) error {
	return l.private(func(p *privateDir, lg *slog.Logger) error {
		if _, err := p.root.Lstat(installMark); !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return &FileError{Path: joinRoot(p.root, installMark), Check: FilePrivateDir, Err: err}
			}
			return fmt.Errorf("%w: an install mark already stands", ErrMisuse)
		}
		if err := syncDir(p.work, ".", lg); err != nil {
			return err
		}
		name := freshWorkName("mark")
		if err := writeWorkFile(p.work, name, record); err != nil {
			_ = p.work.Remove(name)
			return err
		}
		return publishNew(p.root, filepath.Join(workDir, name), installMark, p.root, p.work, lg)
	})
}

// writeWorkFile writes b to the new owner-only file name in work and
// syncs it.
func writeWorkFile(work *os.Root, name string, b []byte) error {
	path := joinRoot(work, name)
	f, err := work.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return &FileError{Path: path, Check: FilePrivateDir, Err: err}
	}
	_, err = filesafe.EnforceMode(f, 0o600)
	if err == nil {
		_, err = f.Write(b)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return &FileError{Path: path, Check: FilePrivateDir, Err: err}
	}
	return nil
}

func (l *Lock) installMark() (record []byte, ok bool, err error) {
	err = l.private(func(p *privateDir, _ *slog.Logger) error {
		path := joinRoot(p.root, installMark)
		f, oerr := ownedfile.Open(p.root, installMark, os.O_RDONLY)
		if errors.Is(oerr, fs.ErrNotExist) {
			return nil
		}
		if oerr != nil {
			return &FileError{Path: path, Check: FileInstall, Err: oerr}
		}
		defer func() { _ = f.Close() }()
		var rerr error
		record, rerr = io.ReadAll(io.LimitReader(f, maxMarkRecord+1))
		switch {
		case rerr != nil:
			return &FileError{Path: path, Check: FileInstall, Err: rerr}
		case len(record) > maxMarkRecord:
			return &FileError{Path: path, Check: FileInstall, Err: errors.New("the record is over 4 KiB")}
		}
		ok = true
		return nil
	})
	if err != nil || !ok {
		return nil, false, err
	}
	return record, true, nil
}

func (l *Lock) clearInstall() error {
	return l.private(func(p *privateDir, lg *slog.Logger) error {
		path := joinRoot(p.root, installMark)
		if _, err := p.root.Lstat(installMark); errors.Is(err, fs.ErrNotExist) {
			return nil
		} else if err != nil {
			return &FileError{Path: path, Check: FileInstall, Err: err}
		}
		if err := syncDir(l.anchor, ".", lg); err != nil {
			return err
		}
		if err := p.root.Remove(installMark); err != nil {
			return &FileError{Path: path, Check: FileInstall, Err: err}
		}
		return syncDir(p.root, ".", lg)
	})
}

func (l *Lock) clearWork() error {
	return l.private(func(p *privateDir, lg *slog.Logger) error { return p.clean(lg) })
}

// markStands refuses a writable open while the install mark
// (Lock.MarkInstall) stands.
func (p *privateDir) markStands() error {
	path := joinRoot(p.root, installMark)
	_, err := p.root.Lstat(installMark)
	switch {
	case err == nil:
		return &FileError{Path: path, Check: FileInstall}
	case errors.Is(err, fs.ErrNotExist):
		return nil
	}
	return &FileError{Path: path, Check: FilePrivateDir, Err: err}
}

func (l *Lock) takeCopy(ctx context.Context, generation string) (c Copy, err error) {
	err = l.private(func(p *privateDir, lg *slog.Logger) error {
		if l.adopted {
			return fmt.Errorf("%w: a DB of the path runs under the Lock", ErrMisuse)
		}
		e, oerr := openSource(ctx, l.anchor, l.path, lg)
		if oerr != nil {
			return oerr
		}
		work, cerr := copyStore(ctx, e, p.work, "copy", "install", lg)
		if xerr := engineClose(e.Close); cerr == nil && xerr != nil {
			cerr = fmt.Errorf("%w: %s: %w", ErrCloseFailed, l.path, xerr)
		}
		if cerr != nil {
			return cerr
		}
		var perr error
		c, perr = publishCopy(p, work, generation, lg)
		return perr
	})
	return c, err
}

// publishCopy publishes work/<work> as copies/old-<n>-<generation> at the
// next number and answers the copy.
func publishCopy(p *privateDir, work, generation string, lg *slog.Logger) (Copy, error) {
	n, err := nextCopyNumber(p.copies)
	if err != nil {
		return Copy{}, err
	}
	name := fmt.Sprintf("old-%d-%s", n, generation)
	to := filepath.Join(copiesDir, name)
	if perr := publishNew(p.root, filepath.Join(workDir, work), to, p.copies, p.work, lg); perr != nil {
		return Copy{}, perr
	}
	fi, err := p.copies.Lstat(name)
	if err != nil {
		return Copy{}, &FileError{Path: joinRoot(p.copies, name), Check: FilePrivateDir, Err: err}
	}
	return Copy{Path: joinRoot(p.copies, name), N: n, Generation: generation, Taken: fi.ModTime().UTC()}, nil
}

// upgradeCopyHook, when set by a test, runs with the path an open's copy
// is about to be published at, after its number is taken.
var upgradeCopyHook func(name string)

// oldCopy is the copy an open whose plan deletes rows takes before its
// commit point: the copy routine writes e's live tables into work/, the
// copy is published as the next copies/old-<n>, and copies/ is pruned to
// keep. It answers the published copy's path.
func oldCopy(ctx context.Context, e *bbolt.DB, p *privateDir, keep int, lg *slog.Logger) (string, error) {
	work, err := copyStore(ctx, e, p.work, "copy", "upgrade", lg)
	if err != nil {
		return "", err
	}
	n, err := nextCopyNumber(p.copies)
	if err != nil {
		return "", err
	}
	name := fmt.Sprintf("old-%d", n)
	if upgradeCopyHook != nil {
		upgradeCopyHook(joinRoot(p.copies, name))
	}
	if err := publishNew(p.root, filepath.Join(workDir, work), filepath.Join(copiesDir, name), p.copies, p.work, lg); err != nil {
		return "", err
	}
	if err := prune(p.copies, keep); err != nil {
		return "", err
	}
	return joinRoot(p.copies, name), nil
}

// nextCopyNumber is 1 plus the highest number among copies' names, 1 when
// there is none: one sequence across both copy kinds.
func nextCopyNumber(copies *os.Root) (int, error) {
	names, err := copyNames(copies)
	if err != nil || len(names) == 0 {
		return 1, err
	}
	return names[0].N + 1, nil
}

// openSource is the copy's read-only open of the live file through the
// anchor: the data file's checks, its page validation and layout read,
// then the engine.
// A Lock carries no Schema, so no planning read runs.
func openSource(ctx context.Context, anchor *os.Root, path string, lg *slog.Logger) (*bbolt.DB, error) {
	f, err := openDataFile(anchor, filepath.Base(path), os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	if err := checkReadOnly(ctx, f, path); err != nil {
		closeDescriptor(f)
		return nil, err
	}
	return startEngine(f, path, true, lg)
}

func (l *Lock) pruneCopies(keep int) error {
	return l.private(func(p *privateDir, _ *slog.Logger) error { return prune(p.copies, keep) })
}

// prune removes every copy of copies below its keep highest numbers.
func prune(copies *os.Root, keep int) error {
	names, err := copyNames(copies)
	if err != nil {
		return err
	}
	var numbers []int
	for _, c := range names {
		if len(numbers) == 0 || numbers[len(numbers)-1] != c.N {
			numbers = append(numbers, c.N)
		}
	}
	if len(numbers) <= keep {
		return nil
	}
	lowest := numbers[keep-1]
	for _, c := range names {
		if c.N >= lowest {
			continue
		}
		if err := filesafe.RemoveFileInRoot(copies, c.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("bolttable: prune the copy %s: %w", joinRoot(copies, c.name), err)
		}
	}
	return nil
}

// copyName is a name of copies/ that parses as a copy's.
type copyName struct {
	name, generation string
	N                int
}

// copyNames lists the names of dir that parse exactly as copies', highest
// number first.
func copyNames(dir *os.Root) ([]copyName, error) {
	entries, err := readDir(dir)
	if err != nil {
		return nil, &FileError{Path: dir.Name(), Check: FilePrivateDir, Err: err}
	}
	var out []copyName
	for _, e := range entries {
		if n, g, ok := parseCopyName(e.Name()); ok {
			out = append(out, copyName{name: e.Name(), generation: g, N: n})
		}
	}
	slices.SortFunc(out, func(a, b copyName) int { return cmp.Or(cmp.Compare(b.N, a.N), cmp.Compare(a.name, b.name)) })
	return out, nil
}

// listCopies reads livePath's copies/ through roots the private directory's
// checks prove, creating nothing; no private directory or copies/ answers
// none.
func listCopies(livePath string) ([]Copy, error) {
	abs, err := storePath(livePath, false)
	if err != nil {
		return nil, err
	}
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, &FileError{Path: abs, Check: FileData, Err: err}
	}
	defer func() { _ = anchor.Close() }()
	copies, err := existingRoot(anchor, privateDirName(filepath.Base(abs)), copiesDir)
	if err != nil || copies == nil {
		return nil, err
	}
	defer func() { _ = copies.Close() }()
	names, err := copyNames(copies)
	if err != nil {
		return nil, err
	}
	out := make([]Copy, 0, len(names))
	for _, c := range names {
		fi, err := copies.Lstat(c.name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, &FileError{Path: joinRoot(copies, c.name), Check: FilePrivateDir, Err: err}
		}
		out = append(out, Copy{Path: joinRoot(copies, c.name), N: c.N, Generation: c.generation, Taken: fi.ModTime().UTC()})
	}
	return out, nil
}

// existingRoot opens the chain of directories names below parent, each
// proven owner-only and no symlink, creating none; a missing one answers
// a nil root.
func existingRoot(parent *os.Root, names ...string) (*os.Root, error) {
	root := parent
	for _, name := range names {
		path := joinRoot(root, name)
		err := filesafe.CheckPrivateDirInRoot(root, name)
		var next *os.Root
		if err == nil {
			next, err = root.OpenRoot(name)
		}
		if root != parent {
			_ = root.Close()
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, &FileError{Path: path, Check: FilePrivateDir, Err: err}
		}
		root = next
	}
	return root, nil
}
