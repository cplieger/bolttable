package bolttable

import (
	"sync"

	"golang.org/x/sys/unix"
)

// FreeSpaceOf answers the free-space call's answer for dir.
func FreeSpaceOf(dir string) (int64, error) { return freeSpace(dir) }

// CountFreeSpace counts the free-space calls until restore is called,
// each still asking the filesystem, and answers the directories asked.
func CountFreeSpace() (asked func() []string, restore func()) {
	var mu sync.Mutex
	var dirs []string
	prev := freeSpace
	freeSpace = func(dir string) (int64, error) {
		mu.Lock()
		dirs = append(dirs, dir)
		mu.Unlock()
		return prev(dir)
	}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), dirs...)
	}, func() { freeSpace = prev }
}

// SetFstatfs makes FilesystemAt's descriptor call answer f.
func SetFstatfs(f func(fd int, st *unix.Statfs_t) error) (restore func()) {
	prev := fstatfs
	fstatfs = f
	return func() { fstatfs = prev }
}
