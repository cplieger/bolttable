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

// private runs fn over the path's private directory, created or proven
// as a writable open does.
func (l *Lock) private(fn func(p *privateDir, lg *slog.Logger) error) error {
	return l.leased(func(lg *slog.Logger) (*privateDir, error) {
		return openPrivateDir(l.anchor, filepath.Base(l.path), lg)
	}, fn)
}

// existing runs fn over the path's private directory only if it exists,
// creating and syncing nothing, so a call with nothing to do changes
// nothing; fn opens the children it needs with existingRoot.
func (l *Lock) existing(fn func(p *privateDir, lg *slog.Logger) error) error {
	return l.leased(func(*slog.Logger) (*privateDir, error) {
		root, err := existingRoot(dataDir(l.anchor), privateDirName(filepath.Base(l.path)))
		if err != nil || root.Root == nil {
			return nil, err
		}
		return &privateDir{root: root}, nil
	}, fn)
}

// leased runs fn under the Lock's mutex, while the lease is held, over the
// private directory open answers, then closes every root it holds; with
// none fn does not run. The mutex keeps Release and an adopting open out
// until fn returns.
func (l *Lock) leased(open func(lg *slog.Logger) (*privateDir, error), fn func(p *privateDir, lg *slog.Logger) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released || l.anchor == nil {
		return fmt.Errorf("%w: the Lock is released", ErrMisuse)
	}
	lg := openLogger(nil, "")
	p, err := open(lg)
	if err != nil || p == nil {
		return err
	}
	err = fn(p, lg)
	if cerr := p.close(); err == nil && cerr != nil {
		err = fileError(FilePrivateDir, p.root.rel, cerr)
	}
	return err
}

func (l *Lock) workFile(kind string) (name string, err error) {
	err = l.private(func(p *privateDir, _ *slog.Logger) error {
		name = joinRoot(p.work.Root, freshWorkName(kind))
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
			return fileError(FileReplace, p.work.path(base), err)
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("%w: Install's name is no regular file in work/", ErrMisuse)
		}
		from := filepath.Join(privateDirName(filepath.Base(l.path)), workDir, base)
		return publishReplace(dataDir(l.anchor), from, filepath.Base(l.path), p.work, lg)
	})
}

func (l *Lock) markInstall(record []byte) error {
	return l.private(func(p *privateDir, lg *slog.Logger) error {
		if _, err := p.root.Lstat(installMark); !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return fileError(FilePrivateDir, p.root.path(installMark), err)
			}
			return fmt.Errorf("%w: an install mark already stands", ErrMisuse)
		}
		if err := syncDir(p.work, lg); err != nil {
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
func writeWorkFile(work dirRoot, name string, b []byte) error {
	path := work.path(name)
	f, err := work.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fileError(FilePrivateDir, path, err)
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
		return fileError(FilePrivateDir, path, err)
	}
	return nil
}

func (l *Lock) installMark() (record []byte, ok bool, err error) {
	err = l.existing(func(p *privateDir, _ *slog.Logger) error {
		path := p.root.path(installMark)
		f, oerr := ownedfile.Open(p.root.Root, installMark, os.O_RDONLY)
		if errors.Is(oerr, fs.ErrNotExist) {
			return nil
		}
		if oerr != nil {
			return fileError(FileInstall, path, oerr)
		}
		defer func() { _ = f.Close() }()
		var rerr error
		record, rerr = io.ReadAll(io.LimitReader(f, maxMarkRecord+1))
		switch {
		case rerr != nil:
			return fileError(FileInstall, path, rerr)
		case len(record) > maxMarkRecord:
			return fileError(FileInstall, path, errMarkTooLarge)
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
	return l.existing(func(p *privateDir, lg *slog.Logger) error {
		path := p.root.path(installMark)
		if _, err := p.root.Lstat(installMark); errors.Is(err, fs.ErrNotExist) {
			return nil
		} else if err != nil {
			return fileError(FileInstall, path, err)
		}
		if err := syncDir(dataDir(l.anchor), lg); err != nil {
			return err
		}
		if err := p.root.Remove(installMark); err != nil {
			return fileError(FileInstall, path, err)
		}
		return syncDir(p.root, lg)
	})
}

func (l *Lock) clearWork() error {
	return l.existing(func(p *privateDir, lg *slog.Logger) error {
		var err error
		if p.work, err = existingRoot(p.root, workDir); err == nil {
			p.copies, err = existingRoot(p.root, copiesDir)
		}
		if err != nil {
			return err
		}
		return p.clean(lg)
	})
}

// markStands refuses a writable open while the install mark
// (Lock.MarkInstall) stands.
func (p *privateDir) markStands() error {
	path := p.root.path(installMark)
	_, err := p.root.Lstat(installMark)
	switch {
	case err == nil:
		return fileError(FileInstall, path, nil)
	case errors.Is(err, fs.ErrNotExist):
		return nil
	}
	return fileError(FilePrivateDir, path, err)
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
		// A goroutine that ends inside copyStore still closes the source.
		closing := false
		defer func() {
			if !closing {
				_ = e.Close()
			}
		}()
		work, cerr := copyStore(ctx, e, p.work, "copy", "install", lg)
		closing = true
		if xerr := engineCause(engineClose(e.Close)); cerr == nil && xerr != nil {
			cerr = fmt.Errorf("%w: %w", ErrCloseFailed, xerr)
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
		return Copy{}, fileError(FilePrivateDir, p.copies.path(name), err)
	}
	return Copy{Path: joinRoot(p.copies.Root, name), N: n, Generation: generation, Taken: fi.ModTime().UTC()}, nil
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
		upgradeCopyHook(joinRoot(p.copies.Root, name))
	}
	if err := publishNew(p.root, filepath.Join(workDir, work), filepath.Join(copiesDir, name), p.copies, p.work, lg); err != nil {
		return "", err
	}
	if err := prune(p.copies, keep); err != nil {
		return "", err
	}
	return joinRoot(p.copies.Root, name), nil
}

// nextCopyNumber is 1 plus the highest number among copies' names, 1 when
// there is none: one sequence across both copy kinds.
func nextCopyNumber(copies dirRoot) (int, error) {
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
	if err := checkReadOnly(ctx, f); err != nil {
		closeDescriptor(f)
		return nil, err
	}
	return startEngine(f, true, lg)
}

func (l *Lock) pruneCopies(keep int) error {
	return l.existing(func(p *privateDir, _ *slog.Logger) error {
		var err error
		if p.copies, err = existingRoot(p.root, copiesDir); err != nil || p.copies.Root == nil {
			return err
		}
		return prune(p.copies, keep)
	})
}

// prune removes every copy of copies below its keep highest numbers.
func prune(copies dirRoot, keep int) error {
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
		if err := filesafe.RemoveFileInRoot(copies.Root, c.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fileError(FilePrivateDir, copies.path(c.name), err)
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
func copyNames(dir dirRoot) ([]copyName, error) {
	entries, err := readDir(dir.Root)
	if err != nil {
		return nil, fileError(FilePrivateDir, dir.rel, err)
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
		return nil, fileError(FileData, "", err)
	}
	defer func() { _ = anchor.Close() }()
	copies, err := existingRoot(dataDir(anchor), privateDirName(filepath.Base(abs)), copiesDir)
	if err != nil || copies.Root == nil {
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
			return nil, fileError(FilePrivateDir, copies.path(c.name), err)
		}
		out = append(out, Copy{Path: joinRoot(copies.Root, c.name), N: c.N, Generation: c.generation, Taken: fi.ModTime().UTC()})
	}
	return out, nil
}

func existingRoot(parent dirRoot, names ...string) (dirRoot, error) {
	root := parent
	for _, name := range names {
		next, err := existingDir(root, name)
		if root.Root != parent.Root {
			_ = root.Close()
		}
		if err != nil || next.Root == nil {
			return dirRoot{}, err
		}
		root = next
	}
	return root, nil
}

func existingDir(parent dirRoot, name string) (dirRoot, error) {
	if present, err := provenIfPresent(parent, name); err != nil || !present {
		return dirRoot{}, err
	}
	return openProven(parent, name)
}
