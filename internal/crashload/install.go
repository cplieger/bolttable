package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/cplieger/bolttable/v2"
)

// The install's phases, copies and replace: storecmd's copy
// of the live file before an install, then the rename of a staged store
// over the data path.
func init() {
	register("copies", runCopy, checkFunc(checkCopy))
	register("replace", runReplace, checkFunc(checkReplaced))
}

// installGeneration is the workload's one install.
const installGeneration = "0123456789abcdef0123456789abcdef-crash"

// The marks of the install's publications.
const (
	markCopyOK       = "file copy ok"
	markReplaceStart = "file replace start" // followed by the staged file's inode
	markReplaceOK    = "file replace ok"
)

func copyPathOf(dir string) string {
	return filepath.Join(privateDirOf(dir), "copies", "old-1-"+installGeneration)
}

// runCopy takes the install's copy of the live store under its lease.
func runCopy(w *workload) error {
	l, err := bolttable.TryLockPath(storePath(w.dir), nil)
	if err != nil {
		return err
	}
	err = w.mark("file copy start")
	if err == nil {
		_, err = l.TakeCopy(context.Background(), installGeneration)
	}
	if err == nil {
		err = w.mark(markCopyOK)
	}
	if rerr := l.Release(); err == nil {
		err = rerr
	}
	return err
}

// runReplace stages the copy's bytes at a WorkFile name and installs it
// over the data path, as storecmd's restore from a copy does.
func runReplace(w *workload) error {
	l, err := bolttable.TryLockPath(storePath(w.dir), nil)
	if err != nil {
		return err
	}
	err = replaceUnder(w, l)
	if rerr := l.Release(); err == nil {
		err = rerr
	}
	return err
}

func replaceUnder(w *workload, l *bolttable.Lock) error {
	name, err := l.WorkFile("restore")
	if err != nil {
		return err
	}
	if serr := stage(name, copyPathOf(w.dir)); serr != nil {
		return serr
	}
	ino, err := inode(name)
	if err != nil {
		return err
	}
	if err := w.mark(markReplaceStart + " " + strconv.FormatUint(ino, 10)); err != nil {
		return err
	}
	if err := l.Install(filepath.Base(name)); err != nil {
		return err
	}
	return w.mark(markReplaceOK)
}

// stage writes src's bytes at the new name dst and syncs them, so Install
// renames a synced, closed store.
func stage(dst, src string) error {
	b, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// checkCopy: a copy at the install's name is never a half-written one, so
// it opens read-only with the workload's declarations. It stands from its
// mark until the first clear's start, whose pruning (Keep 1) removes it.
// Pruning syncs nothing, so a crash may undo that removal until clear 2
// publishes its copy, which syncs copies/.
func checkCopy(img image) error {
	path := copyPathOf(img.dir)
	if _, err := os.Lstat(path); err != nil {
		if slices.Contains(img.marks, markCopyOK) && !slices.Contains(img.marks, markClear(1, "start")) {
			return fmt.Errorf("after %q the copy is gone: %w", markCopyOK, err)
		}
		return nil
	}
	if slices.Contains(img.marks, markClear(2, "ok")) {
		return fmt.Errorf("after %q the install's copy is not pruned", markClear(2, "ok"))
	}
	if err := opensWhole(path); err != nil {
		return fmt.Errorf("the copy: %w", err)
	}
	return nil
}

// checkReplaced: from the replace's mark on, the data path names the
// installed inode.
func checkReplaced(img image) error {
	if !slices.Contains(img.marks, markReplaceOK) {
		return nil
	}
	var want uint64
	for _, m := range img.marks {
		if s, ok := strings.CutPrefix(m, markReplaceStart+" "); ok {
			n, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				return fmt.Errorf("mark %q: %w", m, err)
			}
			want = n
		}
	}
	got, err := inode(storePath(img.dir))
	if err != nil {
		return fmt.Errorf("after %q: %w", markReplaceOK, err)
	}
	if got != want {
		return fmt.Errorf("after %q the data path names inode %d, not the installed %d", markReplaceOK, got, want)
	}
	return nil
}
