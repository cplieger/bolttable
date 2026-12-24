package bolttable

import (
	"encoding/binary"
	"fmt"
	"strconv"

	"go.etcd.io/bbolt"
)

// servedLayout is the one value of the file-wide layout marker this build
// writes and serves; a tag that adds file-wide state no manifest guards
// serves a higher one. Tests set it to play another tag.
var servedLayout uint32 = 4

// LayoutError is every open's answer for a file whose layout key is above
// the layout this build serves. errors.Is(err, ErrNewerBuild) holds; class
// newer.
type LayoutError struct {
	Stored uint32 // the file's layout
	Served uint32 // the highest layout this build serves
}

// Error names both layouts.
func (e *LayoutError) Error() string {
	return ErrNewerBuild.Error() + ": file layout " + strconv.FormatUint(uint64(e.Stored), 10) +
		", this build serves " + strconv.FormatUint(uint64(e.Served), 10)
}

// Is reports whether target is ErrNewerBuild.
func (*LayoutError) Is(target error) bool { return target == ErrNewerBuild }

// checkLayout judges the layout record an open read, ok false when the
// key is absent: ErrFormat for none or one below the build's, a
// *LayoutError above it, CorruptRecord for a value not 4 bytes wide.
func checkLayout(value []byte, ok bool) error {
	if !ok {
		return fmt.Errorf("%w: no layout record", ErrFormat)
	}
	if len(value) != 4 {
		return &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	switch stored := binary.BigEndian.Uint32(value); {
	case stored < servedLayout:
		return fmt.Errorf("%w: layout %d is earlier than this build's %d", ErrFormat, stored, servedLayout)
	case stored > servedLayout:
		return &LayoutError{Stored: stored, Served: servedLayout}
	}
	return nil
}

// The library bucket's records beyond the layout; files.go names the
// fingerprint key and the layout.
// libraryName is the library's namespace in a *CorruptError of its own
// records.
const libraryName = "bolttable"

var (
	schemaKeyName = []byte("schema")
	tablesBucket  = []byte("tables") // each table's tableForm by its ID
	toFillBucket  = []byte("tofill") // the groups an update emptied, each with the reason
	rowsBucket    = []byte("r")
)

// entry is one key and value read from a bucket, copied; value is nil for
// a nested bucket.
type entry struct{ key, value []byte }

// checkLibrary is the open's planning read of the library bucket: the
// schema name (ErrFormat for another), the fixed-width records
// (CorruptRecord) and every table's description. It writes nothing.
func checkLibrary(tx *bbolt.Tx, s *Schema) (map[string]*tableForm, map[string][]byte, error) {
	lib := tx.Bucket(libraryBucket)
	if lib == nil {
		return nil, nil, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	if name := lib.Get(schemaKeyName); string(name) != s.name {
		return nil, nil, fmt.Errorf("%w: the file records another schema than this build's %s", ErrFormat, s.name)
	}
	if len(lib.Get(fpKeyName)) != len(fingerprintKey{}) {
		return nil, nil, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	if _, err := checkedHead(tx); err != nil {
		return nil, nil, err
	}
	return storedForms(tx)
}
