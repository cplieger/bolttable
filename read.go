package bolttable

import (
	"bytes"
	"fmt"

	"github.com/cplieger/bolttable/v2/ordkey"
	"go.etcd.io/bbolt"
)

// Range selects stored keys that start with Prefix, are at or above From
// and below To (a nil bound is none), in byte order or, with Reverse, in
// reverse. A table compares encoded keys, an index index keys; a
// non-unique index visits one key's rows in row-key order. The zero Range
// selects all; an empty one visits nothing, with no error. Reads copy the
// bounds. A scan resumes exactly after a visited key (From = key+0x00, or
// To = key with Reverse) only when each key names one row: a table, a
// unique index, or a non-unique index whose keys are unique per row.
type Range struct {
	Prefix  []byte
	From    []byte
	To      []byte
	Reverse bool
}

// Exact selects exactly key: a table's one row, or every entry of one index
// key. It copies key.
func Exact(key []byte) Range {
	return Range{From: append([]byte{}, key...), To: append(bytes.Clone(key), 0)}
}

// Escape non-unique index bounds to match stored keys and keep their order.
func (rg *Range) bounds(escaped bool) (lo, hi []byte) {
	lo, hi = rg.From, rg.To
	if len(rg.Prefix) > 0 {
		if lo == nil || bytes.Compare(rg.Prefix, lo) > 0 {
			lo = rg.Prefix
		}
		if end := ordkey.PrefixEnd(rg.Prefix); end != nil && (hi == nil || bytes.Compare(end, hi) < 0) {
			hi = end
		}
	}
	copied := func(b []byte) []byte {
		switch {
		case b == nil:
			return nil
		case escaped:
			return escapeKey(make([]byte, 0, len(b)), b)
		}
		return append([]byte{}, b...)
	}
	return copied(lo), copied(hi)
}

var readFaultHook func()

// See guardRead for the restriction on application code in read.
func engineRead[T any](read func() (T, error)) (T, error) {
	return guardRead(func() (T, error) {
		if readFaultHook != nil {
			readFaultHook()
		}
		return read()
	})
}

// Enter r.state first so teardown waits for the read. Read-only opens
// may admit a missing table, so skip access to its bucket on absent.
func (r *ReadTx) admitRead(d *tableDef, what string) (absent bool, err error) {
	switch {
	case d == nil || d.ns.schema != r.schema:
		return false, fmt.Errorf("%w: %s of a declaration of another schema", ErrMisuse, what)
	case r.gate != nil:
		return r.gate.table(d)
	}
	return false, nil
}

func (r *ReadTx) rows(d *tableDef) (*bbolt.Bucket, error) {
	if tb := tableBucket(r.tx, d); tb != nil {
		if b := tb.Bucket(rowsBucket); b != nil {
			return b, nil
		}
	}
	return nil, &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
}

type storedRow struct {
	value  []byte
	found  bool
	nested bool
}

func (r *ReadTx) row(d *tableDef, key []byte) (storedRow, error) {
	return engineRead(func() (storedRow, error) {
		rows, err := r.rows(d)
		if err != nil {
			return storedRow{}, err
		}
		v, found, nested := rowAt(rows, key)
		return storedRow{value: v, found: found, nested: nested}, nil
	})
}

// An empty row is valid. A nested bucket is corruption, so confirm
// that a nil cursor value belongs to a bucket.
func nestedAt(rows *bbolt.Bucket, k, v []byte) bool { return v == nil && rows.Bucket(k) != nil }

func rowAt(rows *bbolt.Bucket, key []byte) (value []byte, found, nested bool) {
	k, v := rows.Cursor().Seek(key)
	if k == nil || !bytes.Equal(k, key) {
		return nil, false, false
	}
	if nestedAt(rows, k, v) {
		return nil, true, true
	}
	return append([]byte{}, v...), true, false
}

// Get returns the row at k. found is false, with a nil error, only when no
// row is stored at k. A stored row that does not decode, or a nested bucket
// at k, answers its *CorruptError. v is decoded into a fresh value from a
// copy of the stored bytes.
func (t *Table[K, V]) Get(r *ReadTx, k K) (v V, found bool, err error) {
	if r == nil || !r.state.enter() {
		return v, false, ErrTxDone
	}
	defer r.state.exit()
	d := t.table()
	absent, err := r.admitRead(d, "Get")
	if err != nil || absent {
		return v, false, err
	}
	key, err := t.encodeKey(k)
	if err != nil {
		return v, false, nil // An unstorable caller key has no stored row to read.
	}
	got, err := r.row(d, key)
	if err != nil || !got.found {
		return v, false, err
	}
	if got.nested {
		return v, false, d.undecodable(key, r.fingerprint(key))
	}
	val, err := d.decode(got.value)
	if err != nil {
		return v, false, d.badValue(key, r.fingerprint(key), err)
	}
	pv, _ := val.(*V)
	return *pv, true, nil
}

// value is a copy of the row or blob header. Use mapped only before the
// next write or the end of the transaction.
func (d *tableDef) rowAt(rows *bbolt.Bucket, key []byte) (value, mapped []byte, found, nested bool) {
	k, v := rows.Cursor().Seek(key)
	if k == nil || !bytes.Equal(k, key) {
		return nil, nil, false, false
	}
	if nestedAt(rows, k, v) {
		return nil, nil, true, true
	}
	return append([]byte{}, d.headerPrefix(v)...), v, true, false
}
