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
			return syncAnswer(dir.rel, false, err)
		}
		return prev(dir, l)
	}
	return func() { syncDir = prev }
}

// SyncAnswer reports a failed or unconfirmed sync as a FileError with
// FileSync.
func SyncAnswer(rel string, durable bool, err error) error {
	return syncAnswer(rel, durable, err)
}

// BirthFingerprintKey writes a new file's fingerprint key in tx and answers
// the fingerprint function it keys.
func BirthFingerprintKey(tx *bbolt.Tx) (func(key []byte) string, error) {
	k, err := newFingerprintKey(tx)
	if err != nil {
		return nil, err
	}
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

// ReadLayout validates the pages and returns the stored layout bytes.
// The boolean reports whether the layout record was found.
func ReadLayout(r io.ReaderAt, size int64) ([]byte, bool, error) {
	c, err := checkPages(r, size)
	if err != nil {
		return nil, false, err
	}
	return c.layout()
}

type LogEventRow struct {
	Name   string
	Level  slog.Level
	Fields []string
}

func LogEventTable() []LogEventRow {
	rows := make([]LogEventRow, 0, len(logEvents))
	for _, e := range &logEvents {
		rows = append(rows, LogEventRow{e.name, e.level, e.fields})
	}
	return rows
}

var LibraryBucket, FingerprintKeyName, LayoutKeyName = libraryBucket, fpKeyName, layoutKeyName
