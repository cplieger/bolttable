package bolttable

import (
	"context"
	"os"

	"github.com/cplieger/go/filesafe"
)

// The free-space hook is package-wide, so restore it before other tests run.
func SetFreeSpace(f func(dir string) (int64, error)) (restore func()) {
	prev := freeSpace
	freeSpace = f
	return func() { freeSpace = prev }
}

func SetCopyCommitHook(f func(n int) error) (restore func()) {
	prev := copyCommitHook
	copyCommitHook = f
	return func() { copyCommitHook = prev }
}

func SetUpgradeCopyHook(f func(name string)) (restore func()) {
	upgradeCopyHook = f
	return func() { upgradeCopyHook = nil }
}

// Inject errors through copyStore's pending-file commit error handling.
func SetCommitPending(f func(pending *os.File) error) (restore func()) {
	prev := commitPendingFile
	commitPendingFile = func(_ context.Context, pf *filesafe.PendingFile) error { return f(pf.File) }
	return func() { commitPendingFile = prev }
}

var PathFree = free
