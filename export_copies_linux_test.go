package bolttable

import (
	"context"
	"os"

	"github.com/cplieger/go/filesafe"
)

// SetFreeSpace makes the copy routine's free-space call answer f for the
// directory it reads.
func SetFreeSpace(f func(dir string) (int64, error)) (restore func()) {
	prev := freeSpace
	freeSpace = f
	return func() { freeSpace = prev }
}

// SetCopyCommitHook makes the n-th commit of a copy's engine, from 1,
// answer f's error before it commits; nil lets it commit.
func SetCopyCommitHook(f func(n int) error) (restore func()) {
	prev := copyCommitHook
	copyCommitHook = f
	return func() { copyCommitHook = prev }
}

// SetUpgradeCopyHook makes f run with the path of each open's copy just
// before it is published, until restore.
func SetUpgradeCopyHook(f func(name string)) (restore func()) {
	upgradeCopyHook = f
	return func() { upgradeCopyHook = nil }
}

// SetCommitPending makes a copy's pending-file commit answer f's error in
// place of committing, f given the pending file, until restore; the copy
// classes that error as it classes the commit's own.
func SetCommitPending(f func(pending *os.File) error) (restore func()) {
	prev := commitPendingFile
	commitPendingFile = func(_ context.Context, pf *filesafe.PendingFile) error { return f(pf.File) }
	return func() { commitPendingFile = prev }
}

// PathFree is free.
var PathFree = free
