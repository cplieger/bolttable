package bolttable

import (
	"fmt"
	"math"

	"golang.org/x/sys/unix"
)

// freeSpace is the module's one free-space call: the bytes available to
// the process on dir's filesystem, statfs Bavail times the block size.
// Tests replace it.
var freeSpace = func(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("bolttable: read the free space of %s: %w", dir, err)
	}
	if st.Bsize <= 0 || st.Bavail > uint64(math.MaxInt64/st.Bsize) {
		return math.MaxInt64, nil
	}
	return int64(st.Bavail) * st.Bsize, nil
}
