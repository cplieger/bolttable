package bolttable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"go.etcd.io/bbolt"
	bolterrors "go.etcd.io/bbolt/errors"
)

type keyPath int

const (
	keyParse  keyPath = iota
	keyFast           // decoded key equals caller's key
	keyBytes          // use the encoded copy as the canonical key
	keyCopied         // copy the encoder's result before deriving the key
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

// Only value encoders with library-owned output can skip the result copy.
func libraryValueCodec[V any](v Codec[V]) bool {
	switch any(v).(type) {
	case jsonCodec[V], blobCodec:
		return true
	}
	return false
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
	return tx.mutate(func() error { return t.put(tx, k, v, condNone) })
}

func (t *Table[K, V]) put(tx *Tx, k K, v *V, cond condition) error {
	d := t.table()
	if err := tx.admit(d, v == nil); err != nil {
		return err
	}
	key, err := t.encodeKey(k)
	if err != nil {
		if cond == condExisting {
			return refused(fmt.Errorf("%w (%s, key %s)", ErrNotFound, d.qualified(), tx.read.fingerprint(key)))
		}
		return err
	}
	value, err := t.encodeValue(v)
	if err != nil {
		return err
	}
	w := &rowWrite{tx: tx, d: d, key: key, value: value, k: k, cond: cond}
	return w.run()
}

// Delete removes the row at k with its derived entries and the rows its
// cascades reach. deleted is false, with a nil error, when no row is stored
// at k, a key that can hold no row (empty or over the table's key limit)
// included. A stored row that does not decode answers its *CorruptError,
// and so does a cascade's child row that does not decode or a via entry
// that names no row producing it, with nothing deleted.
func (t *Table[K, V]) Delete(tx *Tx, k K) (deleted bool, err error) {
	err = tx.mutate(func() error {
		d := t.table()
		if refusal := tx.admit(d, false); refusal != nil {
			return refusal
		}
		key, keyErr := t.encodeKey(k)
		if keyErr != nil {
			return nil
		}
		w := &rowWrite{tx: tx, d: d, key: key, k: k, delete: true}
		if runErr := w.run(); runErr != nil {
			return runErr
		}
		deleted = w.found
		return nil
	})
	return deleted, err
}

// Canonical returns k and v in the form a write of them stores and every
// derived effect reads: it encodes both with t's codecs and decodes each
// into a fresh value, as a write does (the fast path of Uint64Key,
// StringKey, Int64Key and BytesKey included). It writes nothing, takes no
// transaction, and answers a write's encoding refusals and its parse or
// decode refusal as Put would.
func (t *Table[K, V]) Canonical(k K, v *V) (K, *V, error) { //nolint:gocritic // unnamedResult: the key and value results are the exported signature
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

// The caller must first pass through mutate, which rejects an ended
// transaction before admit accesses its engine buckets.
func (tx *Tx) admit(d *tableDef, nilValue bool) error {
	switch {
	case d == nil || d.ns.schema != tx.read.schema:
		return fmt.Errorf("%w: a write to a table of another schema", ErrMisuse)
	case nilValue:
		return fmt.Errorf("%w: a Put of a nil value (table %s)", ErrMisuse, d.qualified())
	}
	if err := tx.refuseInBeforeCommit(d); err != nil {
		return err
	}
	return d.requireBuckets(tableBucket(tx.read.tx, d))
}

func tableBucket(tx *bbolt.Tx, d *tableDef) *bbolt.Bucket {
	ns := tx.Bucket([]byte(d.ns.id))
	if ns == nil {
		return nil
	}
	return ns.Bucket([]byte(d.id))
}

func (d *tableDef) qualified() string { return qualified(d.ns.name, d.name) }

// Keep the encoded key even on a length refusal so the caller can
// fingerprint it. The write must own the returned bytes.
func (t *Table[K, V]) encodeKey(k K) ([]byte, error) {
	d := t.def
	kc, _ := d.keyCodec.(KeyCodec[K])
	key := kc.AppendKey(nil, k)
	if d.keyPath == keyCopied {
		key = owned(key, "key")
	}
	switch {
	case len(key) == 0:
		return key, fmt.Errorf("%w: table %s", ErrEmptyKey, d.qualified())
	case len(key) > bbolt.MaxKeySize:
		return key, fmt.Errorf("%w: table %s: a key of %d bytes, over %d", ErrTooLarge, d.qualified(), len(key), bbolt.MaxKeySize)
	}
	return key, nil
}

// Append encodes the caller's own value, so preserve its error as a
// cause.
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
	// Give canonical decode the same non-nil empty value as a stored row read.
	if value == nil {
		value = []byte{}
	}
	if len(value) > d.maxValue {
		return nil, fmt.Errorf("%w: table %s: a value of %d bytes, over MaxValue %d", ErrTooLarge, d.qualified(), len(value), d.maxValue)
	}
	return value, nil
}

// App encoders can reuse their buffers after returning. Keep the encoded
// key stable for derivation and the value stable for bbolt v1.5.1's
// Bucket.Put, which retains the value bytes until the transaction ends.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/bucket.go
func owned(b []byte, which string) []byte {
	if codecCopyHook != nil {
		codecCopyHook(which)
	}
	return append(make([]byte, 0, len(b)), b...)
}

// Report a codec's refusal of its own encoding without including the
// rejected bytes or its error text.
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
	default:
		ck, err := d.parse(bytes.Clone(key))
		if err != nil {
			return nil, fmt.Errorf("%w: table %s: key codec %q refuses its own encoding", ErrMisuse, d.qualified(), d.keyFormat)
		}
		return ck, nil
	}
}

type rowWrite struct {
	tx     *Tx
	d      *tableDef
	root   *tableDef // the table where a cascade started, for a child row
	k      any
	tb     *bbolt.Bucket
	fp     string
	key    []byte
	value  []byte
	old    []byte // owned old row bytes, limited to the header for blobs
	writes []entryWrite
	checks []uniqueCheck
	deltas []counterDelta
	seq    uint64 // the planned sequence raise, 0 for none
	cond   condition
	found  bool
	delete bool
	hasFP  bool
	nested bool // a nested bucket stands at key: DeleteDamaged removes it
}

type entryWrite struct {
	ix         *indexDef
	key, value []byte
	del        bool
}

type counterDelta struct {
	c             *counterDef
	before, after int64
}

type uniqueCheck struct {
	ix  *indexDef
	key []byte
}

func (w *rowWrite) fingerprint() string {
	if !w.hasFP {
		w.fp, w.hasFP = w.tx.read.fingerprint(w.key), true
	}
	return w.fp
}

// fingerprint answers key's fingerprint under the file's fingerprint key.
func (r *ReadTx) fingerprint(key []byte) string { return r.fp.of(key) }

// Decode the stored row before skipping an identical write so a no-op
// cannot hide damage.
func (w *rowWrite) run() error {
	d := w.d
	w.tb = tableBucket(w.tx.read.tx, d)
	if cursorHook != nil {
		cursorHook()
	}
	old, mapped, found, nested := d.rowAt(w.tb.Bucket(rowsBucket), w.key)
	w.found, w.old = found, old
	if err := w.decide(); err != nil {
		return err
	}
	if w.delete && !w.found {
		return nil
	}
	var oldValue any
	if w.found {
		val, err := d.readDerived(w.old, true)
		if err != nil || nested {
			return d.undecodable(w.key, w.fingerprint())
		}
		oldValue = val
	}
	// mapped is valid here: no write of this call has run yet.
	if !w.delete && w.found && bytes.Equal(mapped, w.value) {
		return nil
	}
	return w.write(oldValue)
}

// Finish planning, uniqueness checks and counter range checks before
// applying writes so a clean refusal cannot follow a partial write.
func (w *rowWrite) write(oldValue any) error {
	ck, cv, err := w.canonicalRow()
	if err != nil {
		return err
	}
	ops, err := w.planned(ck, oldValue, cv)
	if err != nil {
		return err
	}
	w.seq = w.raiseSequence()
	totals, err := w.totals(ops)
	if err != nil {
		return err
	}
	for _, op := range ops {
		if err := op.apply(); err != nil {
			return err
		}
	}
	return w.writeTotals(totals)
}

func (w *rowWrite) planned(ck, oldValue, cv any) ([]*rowWrite, error) {
	if err := w.plan(ck, oldValue, cv); err != nil {
		return nil, err
	}
	ops := []*rowWrite{w}
	if w.delete {
		closure, err := w.closure(ck)
		if err != nil {
			return nil, err
		}
		ops = closure
	}
	return ops, w.check()
}

func (w *rowWrite) canonicalRow() (ck, cv any, err error) {
	if w.delete {
		ck, err = w.d.canonicalKey(w.key, w.k)
		return ck, nil, err
	}
	if w.d.blobs {
		ck, err = w.d.canonicalKey(w.key, w.k)
		h, _ := parseBlobHeader(w.value) // Append wrote the header from the payload
		return ck, h, err
	}
	return w.d.canonical(w.key, w.value, w.k)
}

// Plan the full cascade before writing so damage can stop the delete
// before it changes any row. Track visited rows to stop cycles.
func (w *rowWrite) closure(ck any) ([]*rowWrite, error) {
	seen := map[*tableDef]map[string]bool{w.d: {string(w.key): true}}
	mark := func(d *tableDef, key []byte) bool {
		keys := seen[d]
		if keys == nil {
			keys = map[string]bool{}
			seen[d] = keys
		}
		was := keys[string(key)]
		keys[string(key)] = true
		return was
	}
	ops, keys := []*rowWrite{w}, []any{ck}
	for i := 0; i < len(ops); i++ {
		for _, cs := range ops[i].d.cascades {
			hits, err := cs.deleteChildren(w.tx.read.tx, w.tx.read.fingerprint, ops[i].key, keys[i], mark)
			if err != nil {
				return nil, err
			}
			for _, h := range hits {
				child := &rowWrite{tx: w.tx, d: cs.child, root: w.d, tb: tableBucket(w.tx.read.tx, cs.child), key: h.key, old: h.value, found: true, delete: true}
				if err := child.plan(h.k, h.v, nil); err != nil {
					return nil, err
				}
				ops, keys = append(ops, child), append(keys, h.k)
			}
		}
	}
	return ops, nil
}

func (w *rowWrite) plan(ck, oldValue, cv any) error {
	for _, ix := range w.d.indexes {
		before, after, err := sides(w, oldValue, cv, func(v any) ([]Entry, error) { return ix.entriesOf(ck, v, w.key, w.fingerprint) })
		if err != nil {
			return err
		}
		w.diff(ix, before, after)
	}
	for _, c := range w.d.counters {
		before, after, err := sides(w, oldValue, cv, func(v any) (int64, error) { return c.weightOf(ck, v, w.fingerprint) })
		if err != nil {
			return err
		}
		if before != after {
			w.deltas = append(w.deltas, counterDelta{c: c, before: before, after: after})
		}
	}
	return nil
}

func sides[T any](w *rowWrite, oldValue, cv any, f func(v any) (T, error)) (before, after T, err error) {
	if w.found {
		if before, err = f(oldValue); err != nil {
			return before, after, err
		}
	}
	if !w.delete {
		after, err = f(cv)
	}
	return before, after, err
}

type totalWrite struct {
	c     *counterDef
	total int64
}

// Range-check the exact net total only after summing all deltas so
// intermediate sums can cancel. Skip counters flagged for drift.
func (w *rowWrite) totals(ops []*rowWrite) ([]totalWrite, error) {
	sums := map[*counterDef]*wide{}
	var order []*counterDef
	for _, op := range ops {
		for _, d := range op.deltas {
			a := sums[d.c]
			if a == nil {
				a = &wide{}
				sums[d.c] = a
				order = append(order, d.c)
			}
			a.add(d.after)
			a.sub(d.before)
		}
	}
	var out []totalWrite
	for _, c := range order {
		a := sums[c]
		cb := tableBucket(w.tx.read.tx, c.table).Bucket(countersBucket)
		if a.zero() || c.flagged(cb) {
			continue
		}
		stored, err := c.stored(cb)
		if err != nil {
			return nil, err
		}
		total, ok := a.total(stored)
		if !ok {
			return nil, fmt.Errorf("%w: counter %s", ErrCounterRange, c.qualified())
		}
		out = append(out, totalWrite{c: c, total: total})
	}
	return out, nil
}

func (w *rowWrite) writeTotals(totals []totalWrite) error {
	if w.delete && skipDeleteTotals > 0 {
		skipDeleteTotals--
		return nil
	}
	for _, t := range totals {
		err := tableBucket(w.tx.read.tx, t.c.table).Bucket(countersBucket).Put([]byte(t.c.name), binary.BigEndian.AppendUint64(nil, uint64(t.total))) //nolint:gosec // G115: a total is stored as an int64's two's complement bits
		if err = w.tx.wrote(countersBucket, err); err != nil {
			return writeFailed(&CorruptError{Namespace: t.c.table.ns.name, Table: t.c.table.name, Index: t.c.name, What: CorruptTotal}, "write a counter total", err)
		}
	}
	return nil
}

func (ix *indexDef) entriesOf(k, v any, rowKey []byte, fp func() string) ([]Entry, error) {
	raw, err := ix.call(k, v)
	if err != nil {
		return nil, &CallbackError{Kind: CallbackIndex, Name: ix.qualified(), Key: fp(), Err: err}
	}
	return ix.canonicalEntries(raw, rowKey, fp)
}

func (ix *indexDef) call(k, v any) ([]Entry, error) {
	var entries []Entry
	var err error
	if pe := catch(func() { entries, err = ix.fn(k, v) }); pe != nil {
		return nil, pe
	}
	return entries, err
}

// Remove a unique entry only if it names this row. Check competing
// or malformed claims before overwriting.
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

func (w *rowWrite) ours(ib *bbolt.Bucket, key []byte) bool {
	v, ok := seekExact(ib, key)
	if !ok {
		return false
	}
	rowKey, split := uniqueRowKey(v)
	return split && bytes.Equal(rowKey, w.key)
}

// Test the found key for presence so an entry with no value differs
// from a missing entry. Copy the cursor's value before returning it.
func seekExact(b *bbolt.Bucket, key []byte) ([]byte, bool) {
	k, v := b.Cursor().Seek(key)
	if k == nil || !bytes.Equal(k, key) {
		return nil, false
	}
	return append([]byte{}, v...), true
}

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
		return w.holderCheck(c, bytes.Clone(holder))
	}
	return nil
}

func (w *rowWrite) holderCheck(c uniqueCheck, holder []byte) error {
	d := w.d
	fp := func() string { return w.tx.read.fingerprint(holder) }
	stored, _, found, nested := d.rowAt(w.tb.Bucket(rowsBucket), holder)
	if _, err := c.ix.holder(holder, stored, found, nested, c.key, fp); err != nil {
		return err
	}
	return refused(&ConflictError{Table: d.qualified(), Index: c.ix.qualified(), Key: fp()})
}

// Use the same holder validation for index reads and unique writes so
// both classify dangling or stale entries the same way.
func (ix *indexDef) holder(rowKey, stored []byte, found, nested bool, indexKey []byte, fp func() string) (any, error) {
	d := ix.table
	corrupt := func(what CorruptWhat) error {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, Key: fp(), What: what}
	}
	if !found {
		return nil, corrupt(CorruptIndexDangling)
	}
	k, err := d.parse(bytes.Clone(rowKey))
	if err != nil {
		return nil, corrupt(CorruptIndexRowKey)
	}
	if nested {
		return nil, d.undecodable(rowKey, fp())
	}
	v, err := d.readDerived(stored, true)
	if err != nil {
		return nil, d.undecodable(rowKey, fp())
	}
	entries, err := ix.entriesOf(k, v, rowKey, fp)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if bytes.Equal(e.Key, indexKey) {
			return v, nil
		}
	}
	return nil, corrupt(CorruptIndexStale)
}

// Cascade children bypass admit. Check BeforeCommit restrictions
// here before recording or writing each row.
func (w *rowWrite) apply() error {
	if err := w.tx.refuseInBeforeCommit(w.d); err != nil {
		return err
	}
	w.record()
	rows := w.tb.Bucket(rowsBucket)
	var err error
	switch {
	case w.nested:
		err = rows.DeleteBucket(w.key)
	case w.delete:
		err = rows.Delete(w.key)
	default:
		err = rows.Put(w.key, w.value)
	}
	if err = w.tx.wrote(rowsBucket, err); err != nil {
		// Normal writes reject nested row buckets. DeleteDamaged
		// removes them with DeleteBucket.
		return engineFault("write a row", err)
	}
	for _, e := range w.writes {
		ib := w.tb.Bucket(e.ix.bucket)
		if e.del {
			err = ib.Delete(e.key)
		} else {
			err = ib.Put(e.key, e.value)
		}
		if err = w.tx.wrote(e.ix.bucket, err); err != nil {
			return writeFailed(&CorruptError{Namespace: w.d.ns.name, Table: w.d.name, Index: e.ix.name, Key: w.fingerprint(), What: CorruptIndexEntry}, "write an index entry", err)
		}
	}
	if w.seq != 0 {
		return w.tx.setSequence(w.tb.Bucket(rowsBucket), w.seq)
	}
	return nil
}

func (w *rowWrite) record() {
	r := &w.tx.run
	if !w.d.silent {
		r.touch(w.d.subject(w.key))
	}
	if w.root != nil && r.removals {
		r.removed = append(r.removed, Removed{Table: w.d.qualified(), Key: bytes.Clone(w.key), Old: bytes.Clone(w.old), Header: w.d.blobs, Cause: RemovedByCascade, Root: w.root.qualified()})
	}
}

func (tx *Tx) wrote(bucket []byte, err error) error {
	tx.phys.writes++
	if bucketWriteHook != nil {
		bucketWriteHook(string(bucket))
	}
	if nthWrite.n > 0 {
		nthWrite.n--
		if nthWrite.n == 0 {
			err = nthWrite.err
		}
	}
	return err
}

// Treat bbolt v1.5.1's ErrIncompatibleValue from Bucket.Put or
// Bucket.Delete as stored bucket damage. Route other errors to engineFault.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/bucket.go
func writeFailed(corrupt *CorruptError, step string, err error) error {
	if errors.Is(err, bolterrors.ErrIncompatibleValue) {
		return corrupt
	}
	return engineFault(step, err)
}
