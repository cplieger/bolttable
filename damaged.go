package bolttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"go.etcd.io/bbolt"
)

// DeleteDamaged deletes the row at k only when its stored value does not
// decode in tx, or a nested bucket stands at k, and reports whether it
// deleted one; anything else answers (false, nil) and writes nothing. k is
// Table.Key of the reporting *CorruptError's Subject. The row goes with
// every index entry naming it (one that does not split stays) and its
// cascades, a child that does not decode answering its *CorruptError with
// nothing written; every counter of the table gets its drift flag, and the
// commit logs bolttable.drift.flagged.
func (t *Table[K, V]) DeleteDamaged(tx *Tx, k K) (deleted bool, err error) {
	err = tx.mutate(func() error {
		d := t.table()
		if refused := tx.admit(d, false); refused != nil {
			return refused
		}
		key, keyErr := t.encodeKey(k)
		if keyErr != nil {
			return nil // a key that can hold no row is absent; the key is the caller's untrusted input
		}
		w := &rowWrite{tx: tx, d: d, key: key, k: k, delete: true}
		var runErr error
		deleted, runErr = w.deleteDamaged()
		return runErr
	})
	return deleted, err
}

// Corrupt reports damage the owner of table t finds in row k, a row the
// core codec decodes, as the core reports a row that does not: What
// CorruptRowValue, Namespace and Table as the build declares them, Subject
// from k, and Key, the stored key's fingerprint under r's file. It names
// the row for the owner's own repair. r is the transaction that read the
// row; a nil r, or a k no row can have, leaves Subject and Key empty.
func (t *Table[K, V]) Corrupt(r *ReadTx, k K) *CorruptError {
	d := t.table()
	key, err := t.encodeKey(k)
	if err != nil || r == nil {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptRowValue}
	}
	return d.undecodable(key, r.fingerprint(key))
}

// deleteDamaged is DeleteDamaged's damaged path: it plans every removal
// before its first write. A nested bucket at the key, which no table
// holds, is damage it removes as it removes a row that does not decode.
func (w *rowWrite) deleteDamaged() (bool, error) {
	d := w.d
	w.tb = tableBucket(w.tx.read.tx, d)
	stored, _, found, nested := d.rowAt(w.tb.Bucket(rowsBucket), w.key)
	if !found {
		return false, nil
	}
	if !nested {
		if _, err := d.readDerived(stored, true); err == nil {
			return false, nil
		}
	}
	w.found, w.old, w.nested = true, stored, nested
	ck, err := d.canonicalKey(w.key, w.k)
	if err != nil {
		return false, err
	}
	w.unlink()
	ops, err := w.closure(ck)
	if err != nil {
		return false, err
	}
	for _, op := range ops {
		op.deltas = dropCounters(op.deltas, d)
	}
	totals, err := w.totals(ops)
	if err != nil {
		return false, err
	}
	for _, op := range ops {
		if err := op.apply(); err != nil {
			return false, err
		}
	}
	if err := w.writeTotals(totals); err != nil {
		return false, err
	}
	return true, w.flagCounters("delete_damaged")
}

// unlink plans the deletion of every entry of the table's indexes whose
// row key is the row's: a non-unique entry's bytes after its separator, a
// unique entry's framed row key.
func (w *rowWrite) unlink() {
	for _, ix := range w.d.indexes {
		c := w.tb.Bucket(ix.bucket).Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			var rowKey []byte
			var ok bool
			if ix.unique {
				rowKey, ok = uniqueRowKey(v)
			} else {
				_, rowKey, ok = splitNonUnique(k)
			}
			if ok && bytes.Equal(rowKey, w.key) {
				w.writes = append(w.writes, entryWrite{ix: ix, key: bytes.Clone(k), del: true})
			}
		}
	}
}

// dropCounters removes the deltas of d's counters, whose flags the call
// sets in place of a total.
func dropCounters(deltas []counterDelta, d *tableDef) []counterDelta {
	out := deltas[:0]
	for _, c := range deltas {
		if c.c.table != d {
			out = append(out, c)
		}
	}
	return out
}

// flagCounters sets the drift flag of every counter of w's table, for the
// commit's log line naming code.
func (w *rowWrite) flagCounters(code string) error {
	if len(w.d.counters) == 0 {
		return nil
	}
	cb := w.tb.Bucket(countersBucket)
	for _, c := range w.d.counters {
		err := cb.Put(c.flagKey(), []byte{})
		if err = w.tx.wrote(countersBucket, err); err != nil {
			return writeFailed(&CorruptError{Namespace: w.d.ns.name, Table: w.d.name, Index: c.name, What: CorruptTotal}, "write a drift flag", err)
		}
	}
	w.tx.phys.flag(w.d.id, code)
	return nil
}

// DeleteUnparsableRows deletes every row of table ("namespace.table") whose
// key its codec cannot parse and answers how many: storecmd's store repair
// --delete-unparsable, run with the app stopped. It opens and closes path as
// Open does, under o.Lock, which must back no open (else ErrLocked; no Lock
// or an undeclared table is ErrMisuse). One transaction deletes the rows,
// rebuilds the indexes and recounts the counters, a sum outside int64
// keeping its drift flag; cascade children stay. An undecodable row, or a
// unique key two kept rows produce, answers its *CorruptError, writing nothing.
func DeleteUnparsableRows(ctx context.Context, path string, s *Schema, o Options, table string) (deleted int, err error) { //nolint:gocritic // hugeParam: Options by value is the exported signature
	if o.Lock == nil {
		return 0, fmt.Errorf("%w: DeleteUnparsableRows needs Options.Lock", ErrMisuse)
	}
	d := s.tableNamed(table)
	if d == nil {
		return 0, fmt.Errorf("%w: DeleteUnparsableRows of a table the schema does not declare", ErrMisuse)
	}
	db, err := Open(ctx, path, s, o)
	if err != nil {
		return 0, err
	}
	defer func() {
		// The step is the open's one call and has returned, so Close
		// waits for nothing; its deadline only satisfies Close's rule.
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		if cerr := db.Close(cctx); err == nil && cerr != nil {
			deleted, err = 0, cerr
		}
	}()
	err = db.Update(ctx, func(tx *Tx) error {
		return guardFault("row repair", func() (err error) { deleted, err = tx.deleteUnparsable(d); return err })
	})
	if err != nil {
		return 0, err
	}
	return deleted, nil
}

// tableNamed answers the table whose qualified name is name, nil for none.
func (s *Schema) tableNamed(name string) *tableDef {
	if s == nil {
		return nil
	}
	for _, d := range s.tables {
		if d.qualified() == name {
			return d
		}
	}
	return nil
}

// deleteUnparsable is DeleteUnparsableRows' transaction over d: one walk
// finds the unparsable keys and refuses an undecodable row before any
// write, then the deletions, the index rebuild and the recount.
func (tx *Tx) deleteUnparsable(d *tableDef) (int, error) {
	if err := tx.admit(d, false); err != nil {
		return 0, err
	}
	tb := tableBucket(tx.read.tx, d)
	rows := tb.Bucket(rowsBucket)
	var bad [][]byte
	cur := rows.Cursor()
	for k, v := cur.First(); k != nil; k, v = cur.Next() {
		if nestedAt(rows, k, v) {
			return 0, d.undecodable(k, tx.read.fingerprint(k))
		}
		if _, err := d.parse(bytes.Clone(k)); err != nil {
			bad = append(bad, bytes.Clone(k))
			continue
		}
		if _, err := d.readDerived(v, false); err != nil {
			return 0, d.undecodable(k, tx.read.fingerprint(k))
		}
	}
	if len(bad) == 0 {
		return 0, nil
	}
	for _, k := range bad {
		if !d.silent {
			tx.run.touch(d.subject(k))
		}
		tx.phys.writes++
		if err := rows.Delete(k); err != nil {
			return 0, engineFault("delete a row", err)
		}
	}
	if err := tx.rebuild(d, tb); err != nil {
		return 0, err
	}
	return len(bad), nil
}

// rebuild replaces each index of d with the entries its rows produce and
// writes each counter's recounted total, clearing its drift flag; a sum
// outside int64 sets the flag instead.
func (tx *Tx) rebuild(d *tableDef, tb *bbolt.Bucket) error {
	for _, ix := range d.indexes {
		tx.phys.writes++
		if err := tb.DeleteBucket(ix.bucket); err != nil {
			return engineFault("clear an index", err)
		}
		if _, err := tb.CreateBucket(ix.bucket); err != nil {
			return engineFault("create an index", err)
		}
	}
	sums := make([]wide, len(d.counters))
	cur := tb.Bucket(rowsBucket).Cursor()
	for k, v := cur.First(); k != nil; k, v = cur.Next() {
		if err := tx.rebuildRow(d, tb, bytes.Clone(k), bytes.Clone(d.headerPrefix(v)), sums); err != nil {
			return err
		}
	}
	return tx.recount(d, tb.Bucket(countersBucket), sums)
}

// rebuildRow writes one row's entries into d's emptied indexes and adds
// its weights to sums.
func (tx *Tx) rebuildRow(d *tableDef, tb *bbolt.Bucket, rowKey, value []byte, sums []wide) error {
	fp := func() string { return tx.read.fingerprint(rowKey) }
	ck, err := d.parse(bytes.Clone(rowKey))
	if err != nil {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp(), What: CorruptRowKey}
	}
	cv, err := d.readDerived(value, true)
	if err != nil {
		return d.undecodable(rowKey, fp())
	}
	for _, ix := range d.indexes {
		if err := tx.reindex(d, tb.Bucket(ix.bucket), ix, ck, cv, rowKey, fp); err != nil {
			return err
		}
	}
	for i, c := range d.counters {
		w, err := c.weightOf(ck, cv, fp)
		if err != nil {
			return err
		}
		sums[i].add(w)
	}
	return nil
}

// reindex writes one row's entries for ix into its emptied bucket ib.
func (tx *Tx) reindex(d *tableDef, ib *bbolt.Bucket, ix *indexDef, ck, cv any, rowKey []byte, fp func() string) error {
	entries, err := ix.entriesOf(ck, cv, rowKey, fp)
	if err != nil {
		return err
	}
	for _, e := range entries {
		key := ix.storedKey(e.Key, rowKey)
		if _, taken := seekExact(ib, key); taken && ix.unique {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: ix.name, Key: fp(), What: CorruptDerived}
		}
		tx.phys.writes++
		if err := ib.Put(key, ix.storedValue(e.Value, rowKey)); err != nil {
			return engineFault("write an index entry", err)
		}
	}
	return nil
}

// recount writes each of d's counters' recounted totals sums into cb.
func (tx *Tx) recount(d *tableDef, cb *bbolt.Bucket, sums []wide) error {
	for i, c := range d.counters {
		tx.phys.writes++
		total, ok := sums[i].total(0)
		var err error
		if ok {
			err = cb.Put([]byte(c.name), binary.BigEndian.AppendUint64(nil, uint64(total))) //nolint:gosec // G115: a total is stored as an int64's two's complement bits
			if err == nil {
				err = cb.Delete(c.flagKey())
			}
		} else {
			err = cb.Put(c.flagKey(), []byte{})
		}
		if err != nil {
			return engineFault("write a recounted total", err)
		}
	}
	return nil
}
