package bolttable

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
