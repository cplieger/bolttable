package bolttable

import "os"

// SetMetaWriteHook calls f with the page offset and bytes before each
// durable-meta write. If f returns an error, that write is skipped.
// Call restore to remove the hook.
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

// SetDataSyncHook calls f before the durable-meta data sync until
// restore is called. An error skips the sync and is returned.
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
