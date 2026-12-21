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

// indexDef is an index's declaration, shared by every open of its schema.
type indexDef struct {
	table    *tableDef
	fn       func(k, v any) ([]Entry, error) // the declared function over K and *V
	name     string
	revision string
	bucket   []byte // i:<name> in the table's bucket
	unique   bool
	onHeader bool // a header variant: fn reads a Blobs row's BlobHeader
}

// qualified is the index's name in library-built text.
func (ix *indexDef) qualified() string { return qualified(ix.table.ns.name, ix.table.name, ix.name) }

// bucketNames answers the buckets d's table bucket holds: its rows, each
// index's, and its counters bucket when it declares a counter.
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

// requireBuckets answers a *CorruptError CorruptMissing naming the first
// bucket d records that its table bucket tb lacks, tb included.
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

// id is the index's identity in its table's manifest entry.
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

// defineIndex declares an index whose function fn takes the canonical key
// and what the table's derived structures read: the decoded *V, or a
// Blobs table's BlobHeader when onHeader is set.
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

// errTwoProjections is the canonical entry path's refusal of one index
// key with two projections from one row.
var errTwoProjections = errors.New("bolttable: one row gives an index key two projections")

// canonicalEntries is the canonical entry path for a row whose encoded key
// is rowKey: each entry copied, sorted by key and deduplicated. A key with
// two projections, or an empty key on a unique index, answers a
// *CallbackError; a stored key over the engine's limit ErrTooLarge.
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

// escapeKey appends key with each 0x00 written 0x00 0xFF. It keeps
// prefixes: escapeKey(p) starts escapeKey(k) exactly when p starts k.
func escapeKey(dst, key []byte) []byte {
	for _, c := range key {
		dst = append(dst, c)
		if c == 0 {
			dst = append(dst, 0xFF)
		}
	}
	return dst
}

// splitNonUnique answers a non-unique entry's stored key as its index key
// and row key, each a copy; ok is false for a key that does not split.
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

// storedValue is an entry's value: a unique index stores the row key,
// framed by its uvarint length, then the projection; a non-unique one the
// projection.
func (ix *indexDef) storedValue(projection, rowKey []byte) []byte {
	if !ix.unique {
		return projection
	}
	b := binary.AppendUvarint(make([]byte, 0, binary.MaxVarintLen64+len(rowKey)+len(projection)), uint64(len(rowKey)))
	return append(append(b, rowKey...), projection...)
}

// uniqueRowKey answers the row key a unique entry's stored value names;
// ok is false for a value that does not split.
func uniqueRowKey(v []byte) (rowKey []byte, ok bool) {
	rowKey, _, ok = uniqueSplit(v)
	return rowKey, ok
}

// uniqueSplit answers a unique entry's stored value as the row key it
// names and its projection, each a subslice of v; ok is false for a value
// that does not split.
func uniqueSplit(v []byte) (rowKey, projection []byte, ok bool) {
	r := byteReader{b: v}
	n := r.count()
	if r.bad {
		return nil, nil, false
	}
	return r.b[:n], r.b[n:], true
}
