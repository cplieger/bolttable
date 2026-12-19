package bolttable

import (
	"bytes"
	"fmt"

	"go.etcd.io/bbolt"
)

// IndexHit is one index entry as a read returns it. Its slices are the
// caller's own copies.
type IndexHit[K any] struct {
	IndexKey []byte // the entry's index key, as Entry.Key held it
	RowKey   K      // the key of the row the entry belongs to
	Proj     []byte // the entry's projection; nil when it is empty
}

// Lookup returns the entry under key in a unique index. found is false,
// with a nil error, only when the index holds no entry under key. Lookup
// reads no row, so a hit may name a row that is not stored, or one that no
// longer produces the entry; Row reports each as a *CorruptError
// (CorruptIndexDangling, CorruptIndexStale). An entry that does not split,
// or a nested bucket at key, answers a *CorruptError CorruptIndexEntry, and
// a row key that does not parse CorruptIndexRowKey. On a non-unique index it
// answers ErrMisuse.
func (ix *Index[K, V]) Lookup(r *ReadTx, key []byte) (hit IndexHit[K], found bool, err error) {
	if r == nil || !r.state.enter() {
		return hit, false, ErrTxDone
	}
	defer r.state.exit()
	def := ix.index()
	absent, err := r.admitIndex(def, "Lookup")
	switch {
	case err != nil:
		return hit, false, err
	case !def.unique:
		return hit, false, fmt.Errorf("%w: Lookup on non-unique index %s", ErrMisuse, def.qualified())
	case absent || len(key) == 0 || len(key) > bbolt.MaxKeySize:
		return hit, false, nil // a key that can hold no entry is absent; the key is the caller's input, not stored data
	}
	v, found, err := r.entry(def, key)
	if err != nil || !found {
		return hit, false, err
	}
	hit, err = hitOf[K](r, def, key, v)
	return hit, err == nil, err
}

// Row returns the row hit names, decoded as Get decodes it, only when hit's
// entry still stands in r and the row still produces it. An entry gone or
// naming another row answers found false and a nil error: a write in r moved
// it. A *CorruptError answers an absent row (CorruptIndexDangling), a row that
// no longer produces the entry (CorruptIndexStale), a unique entry that does
// not split or a nested bucket at its key (CorruptIndexEntry) and a row key
// that does not parse (CorruptIndexRowKey). A row that does not decode answers
// Get's *CorruptError, and a failing or panicking extractor a *CallbackError.
func (ix *Index[K, V]) Row(r *ReadTx, hit IndexHit[K]) (v V, found bool, err error) {
	if r == nil || !r.state.enter() {
		return v, false, ErrTxDone
	}
	defer r.state.exit()
	def := ix.index()
	absent, err := r.admitIndex(def, "Row")
	if err != nil || absent {
		return v, false, err
	}
	return rowOf[K, V](r, def, hit)
}

// rowOf is Row's read of hit's entry and row in def, admitted.
func rowOf[K, V any](r *ReadTx, def *indexDef, hit IndexHit[K]) (v V, found bool, err error) {
	d := def.table
	rowKey := d.appendKey(hit.RowKey)
	if len(rowKey) == 0 || len(rowKey) > bbolt.MaxKeySize {
		return v, false, nil
	}
	stored, ok, err := r.entry(def, def.storedKey(hit.IndexKey, rowKey))
	if err != nil || !ok {
		return v, false, err
	}
	if def.unique {
		named, _, split := uniqueSplit(stored)
		if !split {
			return v, false, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: def.name, What: CorruptIndexEntry}
		}
		if _, perr := d.parse(bytes.Clone(named)); perr != nil {
			return v, false, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: def.name, Key: r.fingerprint(named), What: CorruptIndexRowKey}
		}
		if !bytes.Equal(named, rowKey) {
			return v, false, nil
		}
	}
	got, err := r.row(d, rowKey)
	if err != nil {
		return v, false, err
	}
	val, err := def.holder(rowKey, got.value, got.found, got.nested, hit.IndexKey, func() string { return r.fingerprint(rowKey) })
	if err != nil {
		return v, false, err
	}
	if val, err = d.rowValue(val, got.value, rowKey, r); err != nil {
		return v, false, err
	}
	pv, _ := val.(*V)
	return *pv, true, nil
}

func (ix *Index[K, V]) index() *indexDef {
	if ix == nil {
		return nil
	}
	return ix.def
}

// admitIndex is admitRead for a read of ix, which a read-only open
// refuses while a writable open of this build would build ix.
func (r *ReadTx) admitIndex(ix *indexDef, what string) (absent bool, err error) {
	var d *tableDef
	if ix != nil {
		d = ix.table
	}
	absent, err = r.admitRead(d, what)
	if err == nil && !absent && r.gate != nil {
		err = r.gate.index(ix)
	}
	return absent, err
}

// entries answers ix's bucket, a *CorruptError CorruptMissing naming ix
// when it or its table's bucket is missing.
func (r *ReadTx) entries(ix *indexDef) (*bbolt.Bucket, error) {
	if tb := tableBucket(r.tx, ix.table); tb != nil {
		if b := tb.Bucket(ix.bucket); b != nil {
			return b, nil
		}
	}
	return nil, &CorruptError{Namespace: ix.table.ns.name, Table: ix.table.name, Index: ix.name, What: CorruptMissing}
}

// entry reads the value stored at key in ix's bucket, copied. A nested
// bucket at key, which no index holds, answers CorruptIndexEntry naming ix.
func (r *ReadTx) entry(ix *indexDef, key []byte) (value []byte, found bool, err error) {
	got, err := engineRead(func() (storedRow, error) {
		b, berr := r.entries(ix)
		if berr != nil {
			return storedRow{}, berr
		}
		v, ok, nested := rowAt(b, key)
		return storedRow{value: v, found: ok, nested: nested}, nil
	})
	if got.nested {
		return nil, false, &CorruptError{Namespace: ix.table.ns.name, Table: ix.table.name, Index: ix.name, What: CorruptIndexEntry}
	}
	return got.value, got.found, err
}

// hitOf is the hit of the entry stored at key with value, or the
// *CorruptError of an entry that does not split or whose row key does not
// parse.
func hitOf[K any](r *ReadTx, ix *indexDef, key, value []byte) (IndexHit[K], error) {
	var hit IndexHit[K]
	d := ix.table
	var rowKey []byte
	if ix.unique {
		rk, proj, ok := uniqueSplit(value)
		if !ok {
			return hit, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, What: CorruptIndexEntry}
		}
		hit.IndexKey, rowKey, hit.Proj = bytes.Clone(key), bytes.Clone(rk), proj
	} else {
		ik, rk, ok := splitNonUnique(key)
		if !ok {
			return hit, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, What: CorruptIndexEntry}
		}
		hit.IndexKey, rowKey, hit.Proj = ik, rk, value
	}
	if len(hit.Proj) == 0 {
		hit.Proj = nil
	} else {
		hit.Proj = bytes.Clone(hit.Proj)
	}
	k, err := d.parse(rowKey)
	if err != nil {
		return IndexHit[K]{}, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, Key: r.fingerprint(rowKey), What: CorruptIndexRowKey}
	}
	hit.RowKey, _ = k.(K)
	return hit, nil
}
