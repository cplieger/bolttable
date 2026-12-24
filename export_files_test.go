package bolttable

import (
	"io"
	"log/slog"

	"go.etcd.io/bbolt"
)

// SetHostLittleEndian makes the entry points see a host of the given byte
// order until restore is called.
func SetHostLittleEndian(little bool) (restore func()) {
	prev := hostLittleEndian
	hostLittleEndian = func() bool { return little }
	return func() { hostLittleEndian = prev }
}

// SetSyncDir runs f before every directory sync until restore is called; f
// gets the directory's absolute path, and its error replaces the sync's
// answer.
func SetSyncDir(f func(dir string) error) (restore func()) {
	prev := syncDir
	syncDir = func(dir dirRoot, l *slog.Logger) error {
		if err := f(dir.Name()); err != nil {
			return syncAnswer(dir.path("."), false, err)
		}
		return prev(dir, l)
	}
	return func() { syncDir = prev }
}

// SyncAnswer is syncDir's verdict on what filesafe answered for the
// directory at rel.
func SyncAnswer(rel string, durable bool, err error) error {
	return syncAnswer(rel, durable, err)
}

// BirthFingerprintKey writes a new file's fingerprint key in tx and answers
// the fingerprint function it keys.
func BirthFingerprintKey(tx *bbolt.Tx) (func(key []byte) string, error) {
	if err := newFingerprintKey(tx); err != nil {
		return nil, err
	}
	k := fileKey(tx)
	return k.of, nil
}

// CheckPages runs page validation and the reachable-page walk over the size
// bytes of r, answering the chosen meta's high-water mark.
func CheckPages(r io.ReaderAt, size int64) (highWater uint64, err error) {
	c, err := checkPages(r, size)
	if err != nil {
		return 0, err
	}
	return c.meta.pgid, nil
}

// ReadLayout validates r's pages and reads the layout key through them.
func ReadLayout(r io.ReaderAt, size int64) ([]byte, bool, error) {
	c, err := checkPages(r, size)
	if err != nil {
		return nil, false, err
	}
	return c.layout()
}

// LogEventRow is one event of the package's table.
type LogEventRow struct {
	Name   string
	Level  slog.Level
	Fields []string
}

// LogEventTable answers the package's log events.
func LogEventTable() []LogEventRow {
	rows := make([]LogEventRow, 0, len(logEvents))
	for _, e := range &logEvents {
		rows = append(rows, LogEventRow{e.name, e.level, e.fields})
	}
	return rows
}

// LibraryBucket, FingerprintKeyName and LayoutKeyName name the library
// bucket and two of its records.
var LibraryBucket, FingerprintKeyName, LayoutKeyName = libraryBucket, fpKeyName, layoutKeyName

// DescriptorMembers answers each member's path of d with its kind.
func DescriptorMembers(d Descriptor) map[string]string { return d.members }
