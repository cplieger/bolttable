package snapshot

import (
	"path/filepath"
	"syscall"
	"testing"
)

func TestStatusFreeSpaceMatchesStatfs(t *testing.T) {
	lf := importFixture(t, liveOptions{unopened: []string{partData}, edit: func(c *engineConfig) { damage(t, c) }})
	mustOpenFail(t, lf.c.data.live, "damaged")
	var free *uint64
	for _, ps := range lf.s.status(t.Context()).parts {
		if ps.part == partData {
			free = ps.free
		}
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(filepath.Dir(lf.paths.Data), &st); err != nil {
		t.Fatal(err)
	}
	want := st.Bavail * uint64(st.Bsize)
	// Other writers on the disk move the figure between the two reads.
	const slack = 64 << 20
	if free == nil || *free+slack < want || *free > want+slack {
		t.Errorf("free = %v, want within 64 MiB of statfs's %d", free, want)
	}
}
