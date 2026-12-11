package bolttable

import (
	"bytes"
	"fmt"

	"go.etcd.io/bbolt"
)

// keyPath is how the canonical row reads a table's key from its encoding.
type keyPath int

const (
	keyParse  keyPath = iota // ParseKey of the owned encoded key
	keyFast                  // the caller's k: Uint64Key, StringKey and Int64Key parse their encoding to an equal key
	keyBytes                 // BytesKey: the owned encoded key is k
	keyCopied                // an encoder app code writes into (an app codec, OrderedKey): ParseKey, after encoding copies its result
)

func keyPathOf[K any](k KeyCodec[K]) keyPath {
	switch any(k).(type) {
	case Uint64Key, StringKey, Int64Key:
		return keyFast
	case BytesKey:
		return keyBytes
	case TimeKey:
		return keyParse
	}
	return keyCopied
}

// libraryValueCodec reports whether v is a library codec no app encoder
// writes into, whose result encoding does not copy.
func libraryValueCodec[V any](v Codec[V]) bool {
	_, ok := any(v).(jsonCodec[V])
	return ok
}

// Test seams, nil outside tests: bucketWriteHook sees the bucket of every
// pipeline write ("r" or an index's), and codecCopyHook each copy encoding
// makes of an app encoder's result ("key" or "value").
var (
	bucketWriteHook func(bucket string)
	codecCopyHook   func(which string)
)

// Put writes v at k, replacing a stored row (an upsert), with every derived
// effect of the table in the same transaction. A byte-identical row is
// skipped: nothing is written and no subject is recorded.
func (t *Table[K, V]) Put(tx *Tx, k K, v *V) error {
	d := t.table()
	if err := tx.admit(d, v == nil); err != nil {
		return err
	}
	key, err := t.encodeKey(k)
	if err != nil {
		return err
	}
	value, err := t.encodeValue(v)
	if err != nil {
		return err
	}
	w := &rowWrite{tx: tx, d: d, key: key, value: value, k: k}
	return w.run()
}

// Delete removes the row at k with its derived entries. deleted is false,
// with a nil error, when no row is stored at k, a key that can hold no row
// (empty or over the table's key limit) included. A stored row that does
// not decode answers its *CorruptError.
func (t *Table[K, V]) Delete(tx *Tx, k K) (deleted bool, err error) {
	d := t.table()
	if refused := tx.admit(d, false); refused != nil {
		return false, refused
	}
	key, err := t.encodeKey(k)
	if err != nil {
		return false, nil // a key that can hold no row is absent; the key is the caller's untrusted input
	}
	w := &rowWrite{tx: tx, d: d, key: key, k: k, delete: true}
	if err := w.run(); err != nil {
		return false, err
	}
	return w.found, nil
}

// Canonical returns k and v in the form a write of them stores and every
// derived effect reads: it encodes both with t's codecs and decodes each
// into a fresh value, as a write does (the fast path of Uint64Key,
// StringKey, Int64Key and BytesKey included). It writes nothing, takes no
// transaction, and answers a write's encoding refusals and its parse or
// decode refusal as Put would.
func (t *Table[K, V]) Canonical(k K, v *V) (K, *V, error) { //nolint:gocritic // unnamedResult: the signature is the design's API
	var zero K
	d := t.table()
	if d == nil || v == nil {
		return zero, nil, fmt.Errorf("%w: Canonical of a nil table or value", ErrMisuse)
	}
	key, err := t.encodeKey(k)
	if err != nil {
		return zero, nil, err
	}
	value, err := t.encodeValue(v)
	if err != nil {
		return zero, nil, err
	}
	ck, cv, err := d.canonical(key, value, k)
	if err != nil {
		return zero, nil, err
	}
	kk, _ := ck.(K)
	vv, _ := cv.(*V)
	return kk, vv, nil
}

// admit admits the write: a live transaction of this open's schema, a value
// when the write takes one, and every bucket the table records.
func (tx *Tx) admit(d *tableDef, nilValue bool) error {
	switch {
	case tx.read.done.Load():
		return ErrTxDone
	case d == nil || d.ns.schema != tx.read.schema:
		return fmt.Errorf("%w: a write to a table of another schema", ErrMisuse)
	case nilValue:
		return fmt.Errorf("%w: a Put of a nil value (table %s)", ErrMisuse, d.qualified())
	}
	tb := tableBucket(tx.read.tx, d)
	if tb == nil || tb.Bucket(rowsBucket) == nil {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
	}
	for _, ix := range d.indexes {
		if tb.Bucket(ix.bucket) == nil {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, What: CorruptMissing}
		}
	}
	return nil
}

// tableBucket answers d's bucket in tx, nil when it is missing.
func tableBucket(tx *bbolt.Tx, d *tableDef) *bbolt.Bucket {
	ns := tx.Bucket([]byte(d.ns.id))
	if ns == nil {
		return nil
	}
	return ns.Bucket([]byte(d.id))
}

// qualified is the table's name in library-built text.
func (d *tableDef) qualified() string { return qualified(d.ns.name, d.name) }

// encodeKey encodes a key: the codec's encoding in memory the
// write owns, refused when empty or over the engine's key limit.
func (t *Table[K, V]) encodeKey(k K) ([]byte, error) {
	d := t.def
	kc, _ := d.keyCodec.(KeyCodec[K])
	key := kc.AppendKey(nil, k)
	if d.keyPath == keyCopied {
		key = owned(key, "key")
	}
	switch {
	case len(key) == 0:
		return nil, fmt.Errorf("%w: table %s", ErrEmptyKey, d.qualified())
	case len(key) > bbolt.MaxKeySize:
		return nil, fmt.Errorf("%w: table %s: a key of %d bytes, over %d", ErrTooLarge, d.qualified(), len(key), bbolt.MaxKeySize)
	}
	return key, nil
}

// encodeValue encodes a value. An Append error over the caller's
// own value is wrapped as is; a zero-length encoding is a non-nil empty
// value.
func (t *Table[K, V]) encodeValue(v *V) ([]byte, error) {
	d := t.def
	vc, _ := d.valueCodec.(Codec[V])
	value, err := vc.Append(nil, v)
	if err != nil {
		return nil, fmt.Errorf("%w: table %s: value codec %q: %w", ErrMisuse, d.qualified(), d.valueFormat, err)
	}
	if d.copyValue {
		value = owned(value, "value")
	}
	if value == nil {
		value = []byte{}
	}
	if len(value) > bbolt.MaxValueSize {
		return nil, fmt.Errorf("%w: table %s: a value of %d bytes, over %d", ErrTooLarge, d.qualified(), len(value), bbolt.MaxValueSize)
	}
	return value, nil
}

// owned copies an app encoder's result, since bbolt keeps a Put's slices
// until the transaction ends (v1.5.1 bucket.go, Put) and the encoder may
// write to them after it returns.
func owned(b []byte, which string) []byte {
	if codecCopyHook != nil {
		codecCopyHook(which)
	}
	return append(make([]byte, 0, len(b)), b...)
}

// canonical is the canonical row of an owned encoding: the key by d's key
// path (k is the caller's), the value decoded into a fresh V. A refusal of
// bytes the codec has just written is a codec fault naming the table and
// the codec, never the bytes.
func (d *tableDef) canonical(key, value []byte, k any) (ck, cv any, err error) {
	if ck, err = d.canonicalKey(key, k); err != nil {
		return nil, nil, err
	}
	cv, err = d.decode(bytes.Clone(value))
	if err != nil {
		return nil, nil, fmt.Errorf("%w: table %s: value codec %q refuses its own encoding", ErrMisuse, d.qualified(), d.valueFormat)
	}
	return ck, cv, nil
}

func (d *tableDef) canonicalKey(key []byte, k any) (any, error) {
	switch d.keyPath {
	case keyFast:
		return k, nil
	case keyBytes:
		return key, nil
	}
	ck, err := d.parse(bytes.Clone(key))
	if err != nil {
		return nil, fmt.Errorf("%w: table %s: key codec %q refuses its own encoding", ErrMisuse, d.qualified(), d.keyFormat)
	}
	return ck, nil
}

// rowWrite is one call of the write primitive: a Put of value at key, or
// a delete of key.
type rowWrite struct {
	tx     *Tx
	d      *tableDef
	k      any // the caller's key
	tb     *bbolt.Bucket
	fp     string
	key    []byte
	value  []byte
	old    []byte // the stored row, copied; nil when absent
	writes []entryWrite
	checks []uniqueCheck
	found  bool
	delete bool
	hasFP  bool
}

// entryWrite is one planned index write: a Put of value at key in ix's
// bucket, or a delete of key.
type entryWrite struct {
	ix         *indexDef
	key, value []byte
	del        bool
}

// uniqueCheck is a unique index key the new row adds, which check reads
// before any write.
type uniqueCheck struct {
	ix  *indexDef
	key []byte
}

// fingerprint answers the write's row key fingerprint, computed once.
func (w *rowWrite) fingerprint() string {
	if !w.hasFP {
		w.fp, w.hasFP = w.tx.read.fingerprint(w.key), true
	}
	return w.fp
}

// fingerprint answers key's fingerprint under the file's fingerprint key.
func (r *ReadTx) fingerprint(key []byte) string {
	var k fingerprintKey
	lib := r.tx.Bucket(libraryBucket)
	if lib == nil || copy(k[:], lib.Get(fpKeyName)) != len(k) {
		return ""
	}
	return k.of(key)
}

// run reads the stored row, decodes it, skips a write that changes
// nothing, then plans, checks and applies the write.
func (w *rowWrite) run() error {
	d := w.d
	w.tb = tableBucket(w.tx.read.tx, d)
	if k, v := w.tb.Bucket(rowsBucket).Cursor().Seek(w.key); k != nil && bytes.Equal(k, w.key) {
		w.found, w.old = true, append([]byte{}, v...)
	}
	if w.delete && !w.found {
		return nil
	}
	var oldValue any
	if w.found {
		val, err := d.decode(bytes.Clone(w.old))
		if err != nil {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: w.fingerprint(), What: CorruptRowValue}
		}
		oldValue = val
	}
	if !w.delete && w.found && bytes.Equal(w.old, w.value) {
		return nil
	}
	if err := w.plan(oldValue); err != nil {
		return err
	}
	if err := w.check(); err != nil {
		return err
	}
	return w.apply()
}

// plan derives every index's old and new entries through the
// canonical entry path, diffed.
func (w *rowWrite) plan(oldValue any) error {
	d := w.d
	var ck, cv any
	var err error
	if w.delete {
		ck, err = d.canonicalKey(w.key, w.k)
	} else {
		ck, cv, err = d.canonical(w.key, w.value, w.k)
	}
	if err != nil {
		return err
	}
	for _, ix := range d.indexes {
		var before, after []Entry
		if w.found {
			if before, err = ix.entriesOf(ck, oldValue, w.key, w.fingerprint); err != nil {
				return err
			}
		}
		if !w.delete {
			if after, err = ix.entriesOf(ck, cv, w.key, w.fingerprint); err != nil {
				return err
			}
		}
		w.diff(ix, before, after)
	}
	return nil
}

// entriesOf runs ix's function over one row under a recover and passes its
// result through the canonical entry path.
func (ix *indexDef) entriesOf(k, v any, rowKey []byte, fp func() string) ([]Entry, error) {
	raw, err := ix.call(k, v)
	if err != nil {
		return nil, &CallbackError{Kind: CallbackIndex, Name: ix.qualified(), Key: fp(), Err: err}
	}
	return ix.canonicalEntries(raw, rowKey, fp)
}

// call runs ix's function; a panic answers its *PanicError.
func (ix *indexDef) call(k, v any) (entries []Entry, err error) {
	defer func() {
		if p := recover(); p != nil {
			entries, err = nil, recoveredPanic(p)
		}
	}()
	return ix.fn(k, v)
}

// diff plans ix's writes from the row's old and new entries. A
// non-unique entry's stored key ends with the row key, so its removal is
// exact. A unique key is read first: only an entry naming this row is
// removed or rewritten; one naming another row, or one that does not
// split, is that row's claim and is kept, and a key the new row holds
// whose entry is not this row's is checked by check.
func (w *rowWrite) diff(ix *indexDef, before, after []Entry) {
	old := make(map[string][]byte, len(before))
	for _, e := range before {
		old[string(e.Key)] = e.Value
	}
	next := make(map[string]bool, len(after))
	for _, e := range after {
		next[string(e.Key)] = true
	}
	ib := w.tb.Bucket(ix.bucket)
	for _, e := range before {
		if !next[string(e.Key)] && (!ix.unique || w.ours(ib, e.Key)) {
			w.writes = append(w.writes, entryWrite{ix: ix, key: ix.storedKey(e.Key, w.key), del: true})
		}
	}
	for _, e := range after {
		prev, had := old[string(e.Key)]
		ours := !ix.unique || (had && w.ours(ib, e.Key))
		if had && ours && bytes.Equal(prev, e.Value) {
			continue
		}
		if !ours {
			w.checks = append(w.checks, uniqueCheck{ix: ix, key: e.Key})
		}
		w.writes = append(w.writes, entryWrite{ix: ix, key: ix.storedKey(e.Key, w.key), value: ix.storedValue(e.Value, w.key)})
	}
}

// ours reports whether the unique entry stored at key names this row.
func (w *rowWrite) ours(ib *bbolt.Bucket, key []byte) bool {
	v, ok := seekExact(ib, key)
	if !ok {
		return false
	}
	rowKey, split := uniqueRowKey(v)
	return split && bytes.Equal(rowKey, w.key)
}

// seekExact answers the value stored at key in b, copied: a cursor's
// exact match, never a nil lookup.
func seekExact(b *bbolt.Bucket, key []byte) ([]byte, bool) {
	k, v := b.Cursor().Seek(key)
	if k == nil || !bytes.Equal(k, key) {
		return nil, false
	}
	return append([]byte{}, v...), true
}

// check gives each unique key the new row adds whose entry names
// another row the holder check, which tells a conflict from damage.
func (w *rowWrite) check() error {
	for _, c := range w.checks {
		v, ok := seekExact(w.tb.Bucket(c.ix.bucket), c.key)
		if !ok {
			continue
		}
		holder, split := uniqueRowKey(v)
		if !split {
			return &CorruptError{Namespace: w.d.ns.name, Table: w.d.name, Index: c.ix.name, What: CorruptIndexEntry}
		}
		if bytes.Equal(holder, w.key) {
			continue
		}
		if err := w.holderCheck(c, bytes.Clone(holder)); err != nil {
			return err
		}
	}
	return nil
}

// holderCheck reads the row a unique entry names, decoded afresh, and
// answers *ConflictError when its entries for the index still hold the
// key, else the *CorruptError of the entry or the holder.
func (w *rowWrite) holderCheck(c uniqueCheck, holder []byte) error {
	d := w.d
	fp := func() string { return w.tx.read.fingerprint(holder) }
	corrupt := func(what CorruptWhat, index string) error {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: index, Key: fp(), What: what}
	}
	stored, ok := seekExact(w.tb.Bucket(rowsBucket), holder)
	if !ok {
		return corrupt(CorruptIndexDangling, c.ix.name)
	}
	k, err := d.parse(bytes.Clone(holder))
	if err != nil {
		return corrupt(CorruptIndexRowKey, c.ix.name)
	}
	v, err := d.decode(stored)
	if err != nil {
		return corrupt(CorruptRowValue, "")
	}
	entries, err := c.ix.entriesOf(k, v, holder, fp)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if bytes.Equal(e.Key, c.key) {
			return &ConflictError{Table: d.qualified(), Index: c.ix.qualified(), Key: fp()}
		}
	}
	return corrupt(CorruptIndexStale, c.ix.name)
}

// apply writes the row, then each index's planned writes. An engine
// error here is a fault the library's checks prevent.
func (w *rowWrite) apply() error {
	rows := w.tb.Bucket(rowsBucket)
	var err error
	if w.delete {
		err = rows.Delete(w.key)
	} else {
		err = rows.Put(w.key, w.value)
	}
	w.wrote(rowsBucket)
	if err != nil {
		return engineFault("write a row", err)
	}
	for _, e := range w.writes {
		ib := w.tb.Bucket(e.ix.bucket)
		if e.del {
			err = ib.Delete(e.key)
		} else {
			err = ib.Put(e.key, e.value)
		}
		w.wrote(e.ix.bucket)
		if err != nil {
			return engineFault("write an index entry", err)
		}
	}
	return nil
}

func (w *rowWrite) wrote(bucket []byte) {
	w.tx.phys.writes++
	if bucketWriteHook != nil {
		bucketWriteHook(string(bucket))
	}
}
