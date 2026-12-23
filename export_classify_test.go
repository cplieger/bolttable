package bolttable

import (
	"runtime/debug"
	"sync"
)

// Reset the cache on both swaps so each source is read afresh.
// Keep these tests serial and register the restore with t.Cleanup.
func SetBuildInfo(info *debug.BuildInfo, ok bool) (restore func()) {
	prev := readBuildInfo
	readBuildInfo = func() (*debug.BuildInfo, bool) { return info, ok }
	linkedVersion = sync.OnceValue(linkedVersionOf)
	return func() {
		readBuildInfo = prev
		linkedVersion = sync.OnceValue(linkedVersionOf)
	}
}
