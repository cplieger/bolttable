package bolttable

import (
	"os"
	"time"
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

// SetSortBytes makes a sorter write a run every n bytes, and answers the
// undo.
func SetSortBytes(n int) func() {
	was := sortBytes
	sortBytes = n
	return func() { sortBytes = was }
}

// SetSwapHook sets what runs before each step of the swap.
func SetSwapHook(h func(step string) error) { swapHook = h }

// StoredForms answers the description of each table r's file stores, by its
// ID.
func StoredForms(r *ReadTx) map[string]string {
	out := map[string]string{}
	_ = r.tx.Bucket(libraryBucket).Bucket(tablesBucket).ForEach(func(k, v []byte) error {
		out[string(k)] = string(v)
		return nil
	})
	return out
}

// DeclaredForms answers the description of each table s declares, by its
// ID.
func DeclaredForms(s *Schema) map[string]string {
	out := map[string]string{}
	for _, d := range s.tables {
		out[d.id] = string(d.tableForm().encode())
	}
	return out
}

// SetMetaWriteHook runs f in each meta page write of the durable-meta
// step, with the page's offset and the bytes it writes; f's error replaces
// the write.
func SetMetaWriteHook(f func(off int64, b []byte) error) (restore func()) {
	prev := metaWriteAt
	metaWriteAt = func(file *os.File, b []byte, off int64) (int, error) {
		if err := f(off, b); err != nil {
			return 0, err
		}
		return prev(file, b, off)
	}
	return func() { metaWriteAt = prev }
}

// SetDataSyncHook runs f in the durable-meta step's sync of the data file;
// f's error replaces the sync.
func SetDataSyncHook(f func() error) (restore func()) {
	prev := metaSync
	metaSync = func(fd int) error {
		if err := f(); err != nil {
			return err
		}
		return prev(fd)
	}
	return func() { metaSync = prev }
}

// PruneAt removes the files from before an update in the directory dir that
// need not stay at now.
func PruneAt(dir string, now time.Time) error {
	r, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	return prune(dirRoot{Root: r}, now)
}
