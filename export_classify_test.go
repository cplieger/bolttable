package bolttable

import (
	"runtime/debug"
	"sync"
)

// SetBuildInfo makes the build-info read answer info and ok, read afresh
// by the next refusal.
func SetBuildInfo(info *debug.BuildInfo, ok bool) (restore func()) {
	prev := readBuildInfo
	readBuildInfo = func() (*debug.BuildInfo, bool) { return info, ok }
	linkedVersion = sync.OnceValue(linkedVersionOf)
	return func() {
		readBuildInfo = prev
		linkedVersion = sync.OnceValue(linkedVersionOf)
	}
}
