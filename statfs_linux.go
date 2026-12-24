package bolttable

import (
	"fmt"
	"math"

	"golang.org/x/sys/unix"
)

// freeSpace answers the bytes available to
// the process on dir's filesystem, statfs Bavail times the block size.
// Tests replace it.
var freeSpace = func(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("bolttable: read the free space: %w", free(err))
	}
	return availableBytes(&st), nil
}

// availableBytes is st's Bavail times its block size, saturated at the
// largest int64.
func availableBytes(st *unix.Statfs_t) int64 {
	if st.Bsize <= 0 || st.Bavail > uint64(math.MaxInt64/st.Bsize) { //nolint:gosec // Bsize is positive here
		return math.MaxInt64
	}
	return int64(st.Bavail) * st.Bsize //nolint:gosec // Bavail is at most MaxInt64/Bsize here
}
