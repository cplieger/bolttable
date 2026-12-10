package bolttable

// SetMetaWriteHook runs f before each meta page write of the durable-meta
// step, with the page's offset and the bytes it writes; f's error replaces
// the write.
func SetMetaWriteHook(f func(off int64, b []byte) error) (restore func()) {
	prev := metaWriteHook
	metaWriteHook = f
	return func() { metaWriteHook = prev }
}

// SetDataSyncHook runs f before the durable-meta step's sync of the data
// file; f's error replaces the sync.
func SetDataSyncHook(f func() error) (restore func()) {
	prev := dataSyncHook
	dataSyncHook = f
	return func() { dataSyncHook = prev }
}
