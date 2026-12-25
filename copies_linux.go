package bolttable

import (
	"cmp"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"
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

// The older files that stay for seven days are the newest three from before an
// update and the newest three that were replaced. The newest from before an
// update stays for good: it is what GoBack takes.
const (
	keepOld    = 3
	keepOldFor = 7 * 24 * time.Hour
)

// prune removes the older files that need not stay.
func prune(copies dirRoot, now time.Time) error {
	names, err := copyNames(copies)
	if err != nil {
		return err
	}
	seen := map[bool]int{}
	for _, c := range names {
		seen[c.replaced]++
		if seen[c.replaced] == 1 && !c.replaced {
			continue
		}
		fi, err := copies.Lstat(c.name)
		if err != nil {
			return fileError(filePrivateDir, copies.path(c.name), err)
		}
		if seen[c.replaced] <= keepOld && now.Sub(c.aside(fi)) < keepOldFor {
			continue
		}
		if err := copies.Remove(c.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fileError(filePrivateDir, copies.path(c.name), err)
		}
	}
	return nil
}

// copyName is a name of copies/ that parses as a copy's.
type copyName struct {
	kept     time.Time // when it was put aside, zero when the name does not say
	name     string
	N        int
	replaced bool
}

// aside is when the file was put aside: as its name says, or else its last
// status change.
func (c *copyName) aside(fi fs.FileInfo) time.Time {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && c.kept.IsZero() {
		return time.Unix(st.Ctim.Unix())
	}
	return c.kept
}

// copyNames lists the names of dir that parse exactly as copies', highest
// number first.
func copyNames(dir dirRoot) ([]copyName, error) {
	entries, err := readDir(dir.Root)
	if err != nil {
		return nil, fileError(filePrivateDir, dir.path("."), err)
	}
	var out []copyName
	for _, e := range entries {
		if c, ok := parseCopyName(e.Name()); ok {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b copyName) int { return cmp.Compare(b.N, a.N) })
	return out, nil
}

// listCopies reads livePath's copies/, creating nothing; no private
// directory or copies/ answers none.
func listCopies(livePath string) ([]Copy, error) {
	abs, err := storePath(livePath, false)
	if err != nil {
		return nil, err
	}
	anchor, err := os.OpenRoot(filepath.Dir(abs))
	if err != nil {
		return nil, fileError(fileData, abs, err)
	}
	defer func() { _ = anchor.Close() }()
	private, err := dataDir(anchor).existing(privateDirName(filepath.Base(abs)))
	if err == nil {
		defer func() { _ = private.Close() }()
		var copies dirRoot
		if copies, err = private.existing(copiesDir); err == nil {
			defer func() { _ = copies.Close() }()
			return listed(copies)
		}
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return nil, err
}

func listed(copies dirRoot) ([]Copy, error) {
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
			return nil, fileError(filePrivateDir, copies.path(c.name), err)
		}
		out = append(out, Copy{Path: joinRoot(copies.Root, c.name), N: c.N, Replaced: c.replaced, Taken: fi.ModTime().UTC(), Kept: c.kept})
	}
	return out, nil
}
