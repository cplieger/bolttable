package bolttable

import (
	"bytes"
	"errors"
	"fmt"

	"go.etcd.io/bbolt"
)

// DefineIndexOnHeader declares an index whose entries are computed from a
// blob row's key and header. On a Blobs table every index, counter, grouped
// counter and expiry is a header variant. It answers ErrMisuse unless t's
// value codec is one returned by Blobs.
func DefineIndexOnHeader[K any](t *Table[K, Blob], name string, o IndexOptions,
	entries func(k K, h BlobHeader) ([]Entry, error),
) (*Index[K, Blob], error) {
	if err := needBlobs(t.table(), "DefineIndexOnHeader", name); err != nil {
		return nil, declined(t.table(), err)
	}
	return defineIndex(t, name, o, true, entries == nil, func(k, v any) ([]Entry, error) {
		kk, _ := k.(K)
		h, _ := v.(BlobHeader)
		return entries(kk, h)
	})
}

// DefineCounterOnHeader declares a counter whose weights are computed from
// a blob row's key and header. It answers ErrMisuse unless t's value
// codec is one returned by Blobs.
func DefineCounterOnHeader[K any](t *Table[K, Blob], name string, o CounterOptions,
	weight func(k K, h BlobHeader) (int64, error),
) (*Counter[K, Blob], error) {
	if err := needBlobs(t.table(), "DefineCounterOnHeader", name); err != nil {
		return nil, declined(t.table(), err)
	}
	return defineCounter(t, name, o, true, weight == nil, func(k, v any) (int64, error) {
		kk, _ := k.(K)
		h, _ := v.(BlobHeader)
		return weight(kk, h)
	})
}

// needBlobs answers ErrMisuse naming call unless d's value codec is Blobs'.
func needBlobs(d *tableDef, call, name string) error {
	switch {
	case d == nil:
		return fmt.Errorf("%w: %s %q: the table is nil or was not made by DefineTable", ErrMisuse, call, name)
	case !d.blobs:
		return fmt.Errorf("%w: %s on table %s, whose value codec is not one returned by Blobs", ErrMisuse, call, d.qualified())
	}
	return nil
}

// GetBlobHeader reads k's stored header and the stored value's length, with
// no payload copy and no payload page read. found is false, with a nil
// error, only when no row is stored at k. A header that does not parse
// answers a *CorruptError with What CorruptRowValue, and a stored length
// that disagrees with Size one with What CorruptPayload; no hash is
// computed. It answers ErrMisuse unless t's value codec is one returned by
// Blobs. r is a View's, a write transaction's tx.Read() or a ReadDB's read.
func GetBlobHeader[K any](t *Table[K, Blob], r *ReadTx, k K) (h BlobHeader, found bool, err error) {
	if r == nil || !r.state.enter() {
		return h, false, ErrTxDone
	}
	defer r.state.exit()
	d := t.table()
	err = needBlobs(d, "GetBlobHeader", "")
	if err != nil {
		return h, false, err
	}
	absent, err := r.admitRead(d, "GetBlobHeader")
	if err != nil || absent {
		return h, false, err
	}
	key, err := t.encodeKey(k)
	if err != nil {
		return h, false, nil // a key that can hold no row is absent; the key is the caller's input, not stored data
	}
	got, err := engineRead(r, d.readAt("GetBlobHeader"), func() (visit, error) {
		rows, rerr := r.rows(d)
		if rerr != nil {
			return visit{}, rerr
		}
		k, v := rows.Cursor().Seek(key)
		if k == nil || !bytes.Equal(k, key) {
			return visit{}, nil
		}
		return headerVisit(rows, k, v), nil
	})
	if err != nil || !got.ok {
		return h, false, err
	}
	h, err = got.header(d, r)
	return h, err == nil, err
}

// headerVisit is a cursor's entry k, v of rows with only the header's
// bytes of v copied, and the stored length beside them.
func headerVisit(rows *bbolt.Bucket, k, v []byte) visit {
	return visit{key: bytes.Clone(k), value: bytes.Clone(v[:min(len(v), BlobHeaderSize)]), size: len(v), nested: nestedAt(rows, k, v), ok: true}
}

// header parses a header-only visit of d's rows and checks the stored
// length against Size.
func (s *visit) header(d *tableDef, r *ReadTx) (BlobHeader, error) {
	if s.nested {
		return BlobHeader{}, d.undecodable(s.key, r.fingerprint(s.key))
	}
	h, err := parseBlobHeader(s.value)
	if err == nil {
		err = h.checkLength(s.size)
	}
	if err != nil {
		return BlobHeader{}, d.badValue(s.key, r.fingerprint(s.key), err)
	}
	return h, nil
}

// ScanBlobHeaders calls fn with the key and stored header of each row in
// rg, in rg's order (Range.Reverse honoured), until fn returns false or
// an error, and returns fn's error as is. It checks each row as
// GetBlobHeader does, and the context as Table.Scan does (before the
// first row and after every 256). It answers ErrMisuse unless t's value
// codec is one returned by Blobs.
func ScanBlobHeaders[K any](t *Table[K, Blob], r *ReadTx, rg Range, //nolint:gocritic // hugeParam: the Range is the exported signature
	fn func(k K, h BlobHeader) (bool, error),
) error {
	if r == nil || !r.state.enter() {
		return ErrTxDone
	}
	defer r.state.exit()
	d := t.table()
	if err := needBlobs(d, "ScanBlobHeaders", ""); err != nil {
		return err
	}
	absent, err := r.admitRead(d, "ScanBlobHeaders")
	if err != nil || absent {
		return err
	}
	if fn == nil {
		return fmt.Errorf("%w: ScanBlobHeaders of a nil function", ErrMisuse)
	}
	lo, hi := rg.bounds(false)
	return scanHeaders(&cursor{r: r, at: d.readAt("ScanBlobHeaders"), lo: lo, hi: hi, reverse: rg.Reverse, header: true, bucket: func() (*bbolt.Bucket, error) { return r.rows(d) }}, d, fn)
}

// scanHeaders is ScanBlobHeaders' walk of d's rows through c.
func scanHeaders[K any](c *cursor, d *tableDef, fn func(k K, h BlobHeader) (bool, error)) error {
	r := c.r
	for n := 0; ; n++ {
		if err := c.contextEnded(n); err != nil {
			return err
		}
		s, err := c.next()
		if err != nil || !s.ok {
			return err
		}
		k, err := d.parse(s.key)
		if err != nil {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: r.fingerprint(s.key), What: CorruptRowKey}
		}
		h, err := s.header(d, r)
		if err != nil {
			return err
		}
		kk, _ := k.(K)
		if more, err := fn(kk, h); err != nil || !more {
			return err
		}
	}
}

// DecodeRemovedBlob decodes a Removed row of a blob table into its key and
// header. Every removal the library starts on a Blobs table carries the
// header alone, with Header set. A Removed of another table or without
// Header set, or a t whose value codec is not one returned by Blobs,
// answers ErrMisuse; a header that does not parse answers a *CorruptError.
func DecodeRemovedBlob[K any](t *Table[K, Blob], r Removed) (K, BlobHeader, error) { //nolint:gocritic // hugeParam: Removed is the exported signature
	var zero K
	d := t.table()
	if err := needBlobs(d, "DecodeRemovedBlob", ""); err != nil {
		return zero, BlobHeader{}, err
	}
	switch {
	case r.Table != d.qualified():
		return zero, BlobHeader{}, fmt.Errorf("%w: DecodeRemovedBlob of a row of %s on table %s", ErrMisuse, r.Table, d.qualified())
	case !r.Header:
		return zero, BlobHeader{}, fmt.Errorf("%w: DecodeRemovedBlob of a Removed without Header set", ErrMisuse)
	}
	k, err := d.parse(bytes.Clone(r.Key))
	if err != nil {
		return zero, BlobHeader{}, &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptRowKey}
	}
	h, err := parseBlobHeader(r.Old)
	if err != nil {
		return zero, BlobHeader{}, d.undecodable(r.Key, "")
	}
	kk, _ := k.(K)
	return kk, h, nil
}

// headerOnlyRefusals are the seal's refusals of declarations that run in
// the write pipeline and read a Blobs row's payload: a plain index or
// counter of a Blobs table, and a cascade into one naming its owner by
// Owner.
func (s *Schema) headerOnlyRefusals() []string {
	var out []string
	for _, d := range s.tables {
		out = append(out, d.valueReaders()...)
		for _, cs := range d.cascades {
			if cs.child.blobs && cs.owner != nil {
				out = append(out, fmt.Sprintf("cascade %q into Blobs table %q names its owner by Owner, which reads the payload; name it by OwnerKey", cs.name, cs.child.id))
			}
		}
	}
	return out
}

// valueReaders are headerOnlyRefusals' refusals of a Blobs table d's
// plain indexes and counters.
func (d *tableDef) valueReaders() []string {
	if !d.blobs {
		return nil
	}
	var out []string
	for _, ix := range d.indexes {
		if !ix.onHeader {
			out = append(out, fmt.Sprintf("index %q of Blobs table %q reads the payload; declare it with DefineIndexOnHeader", ix.name, d.id))
		}
	}
	for _, c := range d.counters {
		if !c.onHeader {
			out = append(out, fmt.Sprintf("counter %q of Blobs table %q reads the payload; declare it with DefineCounterOnHeader", c.name, d.id))
		}
	}
	return out
}

// rowValue answers the value a read returning d's row at key hands the
// caller, given derived, what the row's derived structures read: derived
// itself, or a Blobs row's stored bytes decoded with their length check.
func (d *tableDef) rowValue(derived any, stored, key []byte, r *ReadTx) (any, error) {
	if !d.blobs {
		return derived, nil
	}
	v, err := d.decode(stored)
	if err != nil {
		return nil, d.badValue(key, r.fingerprint(key), err)
	}
	return v, nil
}

// readDerived answers what d's derived structures read from a stored value b:
// a Blobs table's parsed header, which keeps none of b, or else the value
// decoded from b when copied reports b is the caller's copy, else from a
// copy of it.
func (d *tableDef) readDerived(b []byte, copied bool) (any, error) {
	if d.blobs {
		return parseBlobHeader(b)
	}
	if !copied {
		b = bytes.Clone(b)
	}
	return d.decode(b)
}

// badValue is the *CorruptError of a stored value of d that err refuses:
// What CorruptPayload for a blob whose payload length disagrees with its
// header, else CorruptRowValue.
func (d *tableDef) badValue(key []byte, fp string, err error) *CorruptError {
	ce := d.undecodable(key, fp)
	if errors.Is(err, errBlobPayload) {
		ce.What = CorruptPayload
	}
	return ce
}
