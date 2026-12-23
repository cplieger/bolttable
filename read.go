package bolttable

import (
	"bytes"
	"context"
	"fmt"

	"github.com/cplieger/bolttable/v2/internal/seam"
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

// bounds answers the stored keys rg selects as [lo, hi), each nil for no
// bound and each a copy; escaped writes them as a non-unique index stores
// its keys, which keeps their order.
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

// readFaultHook, nil outside tests, runs inside the guarded engine access
// of every read engineRead runs.
var readFaultHook func()

// readFault is an open's bolttabletest read fault, nil outside tests.
type readFault func(ctx context.Context, at seam.Read) error

// engineRead runs read, which makes only engine calls and copies, under
// guardRead, once r's read fault, asked about at, let it run; app code (a
// codec, a declared function, a scan's fn) runs outside it.
func engineRead[T any](r *ReadTx, at seam.Read, read func() (T, error)) (T, error) {
	if r.fault != nil {
		if err := r.fault(r.ctx, at); err != nil {
			var zero T
			return zero, fmt.Errorf("%w: a test read fault: %w", ErrReadFault, err)
		}
	}
	return guardRead(func() (T, error) {
		if readFaultHook != nil {
			readFaultHook()
		}
		return read()
	})
}

// readAt names call's read of d's rows to the read fault.
func (d *tableDef) readAt(call string) seam.Read {
	return seam.Read{Call: call, Namespace: d.ns.name, Table: d.name}
}

// readAt names call's read of ix to the read fault.
func (ix *indexDef) readAt(call string) seam.Read {
	at := ix.table.readAt(call)
	at.Index = ix.name
	return at
}

// readAt names call's read of c to the read fault.
func (c *counterDef) readAt(call string) seam.Read {
	at := c.table.readAt(call)
	at.Index = c.name
	return at
}

// fileRead names call's read of the file's own records to the read fault.
func fileRead(call string) seam.Read { return seam.Read{Call: call} }

// admitRead admits a read of d by a call that entered r: a declaration
// of this open's schema. On a read-only open it answers the refusal of a
// table the open did not admit, and absent for a declared table the file
// does not hold, which reads as empty.
func (r *ReadTx) admitRead(d *tableDef, what string) (absent bool, err error) {
	switch {
	case d == nil || d.ns.schema != r.schema:
		return false, fmt.Errorf("%w: %s of a declaration of another schema", ErrMisuse, what)
	case r.refused != nil:
		return r.refused(d)
	}
	return false, nil
}

// rows answers d's rows bucket, a *CorruptError CorruptMissing naming d
// when it is missing.
func (r *ReadTx) rows(d *tableDef) (*bbolt.Bucket, error) {
	if tb := tableBucket(r.tx, d); tb != nil {
		if b := tb.Bucket(rowsBucket); b != nil {
			return b, nil
		}
	}
	return nil, &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
}

// storedRow is a row read by key: its value, copied, found false when no
// row is stored, nested for a nested bucket at the key.
type storedRow struct {
	value  []byte
	found  bool
	nested bool
}

// row reads the row at key in d's rows bucket, named at.
func (r *ReadTx) row(at seam.Read, d *tableDef, key []byte) (storedRow, error) {
	return engineRead(r, at, func() (storedRow, error) {
		rows, err := r.rows(d)
		if err != nil {
			return storedRow{}, err
		}
		v, found, nested := rowAt(rows, key)
		return storedRow{value: v, found: found, nested: nested}, nil
	})
}

// nestedAt reports whether the cursor's entry k, v of rows is a nested
// bucket, which no table holds.
func nestedAt(rows *bbolt.Bucket, k, v []byte) bool { return v == nil && rows.Bucket(k) != nil }

// rowAt answers the row stored at key in rows, copied, by a cursor's exact
// match; nested reports a nested bucket at key, which no table holds.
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
		return v, false, nil // a key that can hold no row is absent; the key is the caller's input, not stored data
	}
	got, err := r.row(d.readAt("Table.Get"), d, key)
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

// rowAt is the package rowAt for d's rows: a Blobs table's row keeps only
// its header's bytes copied. mapped is the engine's stored value, valid
// until the transaction's next write.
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
