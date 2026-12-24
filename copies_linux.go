package bolttable

import (
	"cmp"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/cplieger/go/filesafe"
)

// nextCopyNumber is 1 plus the highest number among copies' names, 1 when
// there is none.
func nextCopyNumber(copies dirRoot) (int, error) {
	names, err := copyNames(copies)
	if err != nil || len(names) == 0 {
		return 1, err
	}
	return names[0].N + 1, nil
}

// The files from before an update that stay: the newest always, up to two
// more for seven days.
const (
	keepOld    = 3
	keepOldFor = 7 * 24 * time.Hour
)

// prune removes the files from before an update that need not stay. A file's
// status change is when the update set it aside.
func prune(copies dirRoot, now time.Time) error {
	names, err := copyNames(copies)
	if err != nil {
		return err
	}
	for i, c := range names {
		if i == 0 {
			continue
		}
		fi, err := copies.Lstat(c.name)
		if err != nil {
			return fileError(FilePrivateDir, copies.path(c.name), err)
		}
		if st, ok := fi.Sys().(*syscall.Stat_t); ok && i < keepOld && now.Sub(time.Unix(st.Ctim.Unix())) < keepOldFor {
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
	name string
	N    int
}

// copyNames lists the names of dir that parse exactly as copies', highest
// number first.
func copyNames(dir dirRoot) ([]copyName, error) {
	entries, err := readDir(dir.Root)
	if err != nil {
		return nil, fileError(FilePrivateDir, dir.path("."), err)
	}
	var out []copyName
	for _, e := range entries {
		if n, ok := parseCopyName(e.Name()); ok {
			out = append(out, copyName{name: e.Name(), N: n})
		}
	}
	slices.SortFunc(out, func(a, b copyName) int { return cmp.Compare(b.N, a.N) })
	return out, nil
}

// listCopies reads livePath's copies/ through roots the private directory's
// checks prove, creating nothing; no private directory or copies/ answers
// none.
func listCopies(livePath string, lg *slog.Logger) ([]Copy, error) {
	abs, err := storePath(livePath, false)
	if err != nil {
		return nil, err
	}
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fileError(FileData, abs, err)
	}
	defer func() { _ = anchor.Close() }()
	copies, err := existingRoot(lg, dataDir(anchor), privateDirName(filepath.Base(abs)), copiesDir)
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
		out = append(out, Copy{Path: joinRoot(copies.Root, c.name), N: c.N, Taken: fi.ModTime().UTC()})
	}
	return out, nil
}

func existingRoot(l *slog.Logger, parent dirRoot, names ...string) (dirRoot, error) {
	root := parent
	for _, name := range names {
		next, err := existingDir(l, root, name)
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

func existingDir(l *slog.Logger, parent dirRoot, name string) (dirRoot, error) {
	if present, err := provenIfPresent(parent, name); err != nil || !present {
		return dirRoot{}, err
	}
	root, _, err := openProven(parent, name, l, nil)
	return root, err
}
