package bolttable

import (
	"encoding/binary"
	"fmt"

	"go.etcd.io/bbolt"
)

// servedLayout is the one value of the file-wide layout marker this build
// writes and serves; a tag that adds file-wide state no manifest guards
// serves a higher one. Tests set it to play another tag.
var servedLayout uint32 = 5

// checkLayout judges the layout record an open read, ok false when the
// key is absent: ErrFormat for none or one below the build's, ErrNewerBuild
// above it, corruptRecord for a value not 4 bytes wide.
func checkLayout(value []byte, ok bool) error {
	if !ok {
		return fmt.Errorf("%w: no layout record", ErrFormat)
	}
	if len(value) != 4 {
		return &CorruptError{Namespace: libraryName, What: corruptRecord}
	}
	switch stored := binary.BigEndian.Uint32(value); {
	case stored < servedLayout:
		return fmt.Errorf("%w: layout %d is earlier than this build's %d", ErrFormat, stored, servedLayout)
	case stored > servedLayout:
		return fmt.Errorf("%w: its layout is %d, this build knows %d", ErrNewerBuild, stored, servedLayout)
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
// schema name (ErrFormat for another), the fingerprint key
// (corruptRecord) and every table's description. It writes nothing.
func checkLibrary(tx *bbolt.Tx, s *Schema) (map[string]*tableForm, map[string][]byte, error) { //nolint:gocritic // unnamedResult: the comment names them
	lib := tx.Bucket(libraryBucket)
	if lib == nil {
		return nil, nil, &CorruptError{Namespace: libraryName, What: corruptRecord}
	}
	if name := lib.Get(schemaKeyName); string(name) != s.name {
		return nil, nil, fmt.Errorf("%w: the file records another schema than this build's %s", ErrFormat, s.name)
	}
	if len(lib.Get(fpKeyName)) != len(fingerprintKey{}) {
		return nil, nil, &CorruptError{Namespace: libraryName, What: corruptRecord}
	}
	if b := lib.Bucket(toFillBucket); b != nil {
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if _, err := unsealed(libraryName, k, v); err != nil {
				return nil, nil, &CorruptError{Namespace: libraryName, What: corruptRecord}
			}
		}
	}
	return storedForms(tx, s)
}

// libraryRecord answers the library's own record name of tx's file, nil for
// none.
func libraryRecord(tx *bbolt.Tx, name []byte) ([]byte, error) {
	v := tx.Bucket(libraryBucket).Get(name)
	if v == nil {
		return nil, nil
	}
	v, err := unsealed(libraryName, name, v)
	if err != nil {
		return nil, &CorruptError{Namespace: libraryName, What: corruptRecord}
	}
	return v, nil
}
