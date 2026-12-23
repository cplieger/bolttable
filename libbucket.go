package bolttable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"

	"go.etcd.io/bbolt"
)

// Bump servedLayout for incompatible file-wide changes that manifests
// cannot detect, so older builds refuse the file.
var servedLayout uint32 = 3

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

func checkLayout(value []byte, ok bool) error {
	if !ok {
		return fmt.Errorf("%w: no layout record", ErrFormat)
	}
	if len(value) != 4 {
		return &CorruptError{Namespace: libraryName, Record: LibraryLayout, What: CorruptRecord}
	}
	switch stored := binary.BigEndian.Uint32(value); {
	case stored < servedLayout:
		return fmt.Errorf("%w: layout %d is earlier than this build's %d", ErrFormat, stored, servedLayout)
	case stored > servedLayout:
		return &LayoutError{Stored: stored, Served: servedLayout}
	}
	return nil
}

// libraryName is shared by the bucket name and CorruptRecord errors.
const libraryName = "bolttable"

var (
	schemaKeyName     = []byte("schema")
	generationKeyName = []byte(LibraryGeneration)
	manifestBucket    = []byte("manifest")
	rowsBucket        = []byte("r")
)

func storedManifests(tx *bbolt.Tx, s *Schema) ([]*manifest, error) {
	entries, err := manifestEntries(tx)
	if err != nil {
		return nil, err
	}
	return decodeManifests(s, entries)
}

// entry is one key and value read from a bucket, copied; value is nil for
// a nested bucket.
type entry struct{ key, value []byte }

// Limit this to engine calls and copies so guardRead can classify a
// panic here as a file error.
func manifestEntries(tx *bbolt.Tx) ([]entry, error) {
	lib := tx.Bucket(libraryBucket)
	if lib == nil {
		return nil, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	mb := lib.Bucket(manifestBucket)
	if mb == nil {
		return nil, &CorruptError{Namespace: libraryName, What: CorruptManifest}
	}
	var out []entry
	c := mb.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		out = append(out, entry{bytes.Clone(k), bytes.Clone(v)})
	}
	return out, nil
}

// Check tables and namespaces in one file-wide ID space.
// Reserve namespace IDs first to catch clashes with later entries.
func decodeManifests(s *Schema, entries []entry) ([]*manifest, error) {
	out := make([]*manifest, 0, len(entries))
	held := map[string]bool{}
	for _, e := range entries {
		held[string(e.key)] = true
	}
	for _, e := range entries {
		if e.value == nil {
			return nil, s.manifestFault(string(e.key), "")
		}
		m, err := decodeManifest(s, string(e.key), e.value)
		if err != nil {
			return nil, err
		}
		for i := range m.tables {
			id := m.tables[i].id
			if held[id] {
				return nil, s.manifestFault(m.namespace, id)
			}
			held[id] = true
		}
		out = append(out, m)
	}
	return out, nil
}

// checkLibrary is read-only so it can validate a read-only open.
func checkLibrary(tx *bbolt.Tx, s *Schema) ([]*manifest, error) {
	lib := tx.Bucket(libraryBucket)
	if lib == nil {
		return nil, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	if name := lib.Get(schemaKeyName); string(name) != s.name {
		return nil, fmt.Errorf("%w: the file records another schema than this build's %s", ErrFormat, s.name)
	}
	if rec := malformedRecord(lib); rec != "" {
		return nil, &CorruptError{Namespace: libraryName, Record: rec, What: CorruptRecord}
	}
	if _, err := checkedHead(tx); err != nil {
		return nil, err
	}
	manifests, err := storedManifests(tx, s)
	if err != nil {
		return nil, err
	}
	recorded := map[string]*manifest{}
	for _, m := range manifests {
		recorded[m.namespace] = m
		if cerr := crossCheck(tx.Bucket([]byte(m.namespace)), m, s); cerr != nil {
			return nil, cerr
		}
	}
	c := tx.Cursor()
	for name, _ := c.First(); name != nil; name, _ = c.Next() {
		if _, ok := recorded[string(name)]; !ok && !bytes.Equal(name, libraryBucket) {
			return nil, s.manifestFault(string(name), "")
		}
	}
	return manifests, nil
}

// Validate attempts before retired so retiredWell can read a counter of
// known width.
func malformedRecord(lib *bbolt.Bucket) LibraryRecord {
	a, r := lib.Get(attemptsKeyName), lib.Get(attemptKeyName)
	switch {
	case len(lib.Get(fpKeyName)) != len(fingerprintKey{}):
		return LibraryFingerprintKey
	case len(lib.Get(generationKeyName)) != 8:
		return LibraryGeneration
	case lib.Bucket(attemptsKeyName) != nil, a != nil && (len(a) != 8 || binary.BigEndian.Uint64(a) == 0):
		return LibraryAttempts
	case lib.Bucket(attemptKeyName) != nil, r != nil && (a == nil || !bytes.Equal(r, a)):
		return LibraryAttempt
	case lib.Get(stagingBucket) != nil, r == nil && lib.Bucket(stagingBucket) != nil:
		return LibraryStaging
	case lib.Get(retiredBucket) != nil, !retiredWell(lib.Bucket(retiredBucket), a, r):
		return LibraryRetired
	}
	return ""
}

func retiredWell(retired *bbolt.Bucket, last, active []byte) bool {
	if retired == nil {
		return true
	}
	c := retired.Cursor()
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		if retired.Bucket(k) == nil || len(k) != 8 || last == nil || bytes.Equal(k, active) {
			return false
		}
		if n := binary.BigEndian.Uint64(k); n == 0 || n > binary.BigEndian.Uint64(last) {
			return false
		}
	}
	return true
}

// crossCheck uses manifestFault to name bucket mismatches.
func crossCheck(ns *bbolt.Bucket, m *manifest, s *Schema) error {
	if ns == nil {
		return s.manifestFault(m.namespace, "")
	}
	for i := range m.tables {
		if id := m.tables[i].id; ns.Bucket([]byte(id)) == nil {
			return s.manifestFault(m.namespace, id)
		}
	}
	c := ns.Cursor()
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		if !slices.ContainsFunc(m.tables, func(t tableEntry) bool { return t.id == string(k) }) {
			return s.manifestFault(m.namespace, string(k))
		}
	}
	return nil
}
