package bolttable

import "os"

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
