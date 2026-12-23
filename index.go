package bolttable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"go.etcd.io/bbolt"
)

// Entry is one index entry a row produces: Key is the index key, Value the
// projection a lookup or scan returns without reading the row. The library
// copies both before it calls any declared function again, so a function
// may reuse its buffers.
type Entry struct {
	Key, Value []byte
}

// IndexOptions configures an index.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type IndexOptions struct {
	Unique   bool   // each index key names at most one row
	Revision string // never empty; changes whenever entries changes what it returns for a stored row
}

// Index is a declared index of a table whose keys are K and values V.
type Index[K, V any] struct{ def *indexDef }

// Opens of the same schema share indexDef, so keep per-open state elsewhere.
type indexDef struct {
	table    *tableDef
	fn       func(k, v any) ([]Entry, error)
	name     string
	revision string
	bucket   []byte
	unique   bool
	onHeader bool // a header variant: fn reads a Blobs row's BlobHeader
}

func (ix *indexDef) qualified() string { return qualified(ix.table.ns.name, ix.table.name, ix.name) }

func (d *tableDef) bucketNames() [][]byte {
	names := make([][]byte, 0, 2+len(d.indexes))
	names = append(names, rowsBucket)
	for _, ix := range d.indexes {
		names = append(names, ix.bucket)
	}
	if len(d.counters) > 0 {
		names = append(names, countersBucket)
	}
	return names
}

func (d *tableDef) requireBuckets(tb *bbolt.Bucket) error {
	if tb == nil || tb.Bucket(rowsBucket) == nil {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
	}
	for _, ix := range d.indexes {
		if tb.Bucket(ix.bucket) == nil {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, What: CorruptMissing}
		}
	}
	if len(d.counters) > 0 && tb.Bucket(countersBucket) == nil {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: d.counters[0].name, What: CorruptMissing}
	}
	return nil
}

// kind is the index's identity kind byte in the manifest.
func (ix *indexDef) kind() byte {
	if ix.unique {
		return 'u'
	}
	return 'i'
}

func (ix *indexDef) id() derivedID {
	return derivedID{kind: ix.kind(), name: ix.name, revision: ix.revision}
}

// DefineIndex declares an index whose entries are computed from each row.
// entries may return no entry (the row is not indexed) or several. name
// follows the ID character rules and is unique among t's indexes. It
// answers ErrMisuse, naming the index and the rule, for a nil table or
// function, a name outside the rules or taken, a Revision outside the
// declared-revision rules, an empty Revision (the message carries a fresh
// random one to paste), or a sealed schema.
func DefineIndex[K, V any](t *Table[K, V], name string, o IndexOptions,
	entries func(k K, v *V) ([]Entry, error),
) (*Index[K, V], error) {
	return defineIndex(t, name, o, false, entries == nil, func(k, v any) ([]Entry, error) {
		kk, _ := k.(K)
		vv, _ := v.(*V)
		return entries(kk, vv)
	})
}

// fn must accept the canonical K and a decoded *V for writes and rebuilds.
// With onHeader set, the second argument must be a BlobHeader.
func defineIndex[K, V any](t *Table[K, V], name string, o IndexOptions, onHeader, nilFn bool, fn func(k, v any) ([]Entry, error)) (*Index[K, V], error) {
	d := t.table()
	if d == nil {
		return nil, fmt.Errorf("%w: index %q: the table is nil or was not made by DefineTable", ErrMisuse, name)
	}
	s := d.ns.schema
	if err := s.refuse(nil); err != nil {
		return nil, err
	}
	if r := d.checkIndex(name, o.Revision, nilFn); r != "" {
		return nil, s.refuse(fmt.Errorf("%w: index %q of table %q: %s", ErrMisuse, name, d.id, r))
	}
	ix := &indexDef{table: d, name: name, revision: o.Revision, unique: o.Unique, bucket: []byte("i:" + name), fn: fn, onHeader: onHeader}
	d.indexes = append(d.indexes, ix)
	return &Index[K, V]{def: ix}, nil
}

func (d *tableDef) checkIndex(name, revision string, nilFn bool) string {
	switch {
	case d.ns.schema.sealed.Load():
		return errSealed
	case nilFn:
		return "the entries function is nil"
	case !validID(name):
		return "a name " + idChars
	case slices.ContainsFunc(d.indexes, func(ix *indexDef) bool { return ix.name == name }):
		return "the name is taken by another index of the table"
	}
	return persistedRevision(revision, "IndexOptions")
}

var errTwoProjections = errors.New("bolttable: one row gives an index key two projections")

// Sort by key and projection so identical entries collapse before
// checking for conflicting projections under one key.
func (ix *indexDef) canonicalEntries(raw []Entry, rowKey []byte, fp func() string) ([]Entry, error) {
	out := make([]Entry, len(raw))
	for i, e := range raw {
		out[i] = Entry{Key: bytes.Clone(e.Key), Value: bytes.Clone(e.Value)}
		if out[i].Value == nil {
			out[i].Value = []byte{}
		}
	}
	slices.SortFunc(out, func(a, b Entry) int { return cmp.Or(bytes.Compare(a.Key, b.Key), bytes.Compare(a.Value, b.Value)) })
	out = slices.CompactFunc(out, func(a, b Entry) bool { return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) })
	for i, e := range out {
		var refusal error
		switch {
		case i > 0 && bytes.Equal(e.Key, out[i-1].Key):
			refusal = errTwoProjections
		case ix.unique && len(e.Key) == 0:
			refusal = ErrEmptyKey
		}
		if refusal != nil {
			return nil, &CallbackError{Kind: CallbackIndex, Name: ix.qualified(), Key: fp(), Err: refusal}
		}
		if n := len(ix.storedKey(e.Key, rowKey)); n > bbolt.MaxKeySize {
			return nil, fmt.Errorf("%w: %s: a stored index key of %d bytes, over %d", ErrTooLarge, ix.qualified(), n, bbolt.MaxKeySize)
		}
	}
	return out, nil
}

// storedKey is an entry's key in the index bucket: a unique index stores
// the index key; a non-unique one the index key with each 0x00 written
// 0x00 0xFF, then 0x00 0x01 and the row key, so its entries for one
// index key sort together and each names its row exactly.
func (ix *indexDef) storedKey(key, rowKey []byte) []byte {
	if ix.unique {
		return key
	}
	b := escapeKey(make([]byte, 0, len(key)+2+len(rowKey)), key)
	return append(append(b, 0, 1), rowKey...)
}

// Keep escaped prefix matches equivalent to raw prefix matches for non-unique scans.
func escapeKey(dst, key []byte) []byte {
	for _, c := range key {
		dst = append(dst, c)
		if c == 0 {
			dst = append(dst, 0xFF)
		}
	}
	return dst
}

// splitNonUnique returns independent copies of both decoded keys.
func splitNonUnique(stored []byte) (indexKey, rowKey []byte, ok bool) {
	indexKey = []byte{}
	for i := 0; i < len(stored); i++ {
		if stored[i] != 0 {
			indexKey = append(indexKey, stored[i])
			continue
		}
		if i+1 == len(stored) {
			return nil, nil, false
		}
		switch stored[i+1] {
		case 0xFF:
			indexKey = append(indexKey, 0)
			i++
		case 1:
			return indexKey, bytes.Clone(stored[i+2:]), true
		default:
			return nil, nil, false
		}
	}
	return nil, nil, false
}

// Keep unique value framing in sync with uniqueSplit so stored entries decode.
func (ix *indexDef) storedValue(projection, rowKey []byte) []byte {
	if !ix.unique {
		return projection
	}
	b := binary.AppendUvarint(make([]byte, 0, binary.MaxVarintLen64+len(rowKey)+len(projection)), uint64(len(rowKey)))
	return append(append(b, rowKey...), projection...)
}

func uniqueRowKey(v []byte) (rowKey []byte, ok bool) {
	rowKey, _, ok = uniqueSplit(v)
	return rowKey, ok
}

// uniqueSplit returns slices backed by v.
func uniqueSplit(v []byte) (rowKey, projection []byte, ok bool) {
	r := byteReader{b: v}
	n := r.count()
	if r.bad {
		return nil, nil, false
	}
	return r.b[:n], r.b[n:], true
}
