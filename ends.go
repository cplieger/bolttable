package bolttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

// EndOptions says when the records of a table end.
type EndOptions[K, V any] struct {
	// At answers when the record ends; the zero time for never. It answers the
	// same for the same record, whatever the time is.
	At func(k K, v *V) time.Time
	// Ended runs in the save that removes an ended record, for what goes with
	// it: a line in a log, something it held. Its error keeps the record, and
	// the cleaner tries again later. May be nil.
	Ended func(tx *Tx, k K, v *V) error
	// Revision changes whenever At answers something else for a stored record.
	Revision string
}

// ending is a table's DefineEnd.
type ending struct {
	at    func(k, v any) time.Time
	ended func(tx *Tx, k, v any) error
	index *indexDef // the records by their end
}

// endsIndex is the name of the list DefineEnd keeps.
const endsIndex = "ends"

// DefineEnd declares that records of t end by themselves. From its end on no
// read answers a record any more, and a write meets it as if it were gone. The
// records that ended go with their entries and what cascades from them: up to
// 200 at each Open, and while the DB is open within a second of their end or
// a minute at most. Until then a Counter counts them. A table has
// one end at most.
func DefineEnd[K, V any](t *Table[K, V], o EndOptions[K, V]) error {
	d := t.table()
	if d == nil {
		return fmt.Errorf("%w: an end of a nil table", ErrMisuse)
	}
	if o.At == nil {
		return declined(d, fmt.Errorf("%w: the end of table %q: At is nil", ErrMisuse, d.id))
	}
	e := &ending{at: func(k, v any) time.Time {
		kk, _ := k.(K)
		vv, _ := v.(*V)
		return o.At(kk, vv)
	}}
	if o.Ended != nil {
		e.ended = func(tx *Tx, k, v any) error {
			kk, _ := k.(K)
			vv, _ := v.(*V)
			return o.Ended(tx, kk, vv)
		}
	}
	ix, err := DefineIndex(t, endsIndex, IndexOptions{Revision: o.Revision}, func(k K, v *V) ([]Entry, error) {
		at := o.At(k, v)
		if at.IsZero() {
			return nil, nil
		}
		return []Entry{{Key: endKey(at)}}, nil
	})
	if err != nil {
		return err
	}
	e.index = ix.def
	d.ends = e
	return nil
}

// endKey orders times as bytes.
func endKey(t time.Time) []byte {
	n := t.UnixNano()
	switch { // beyond the years 1678 to 2262 it wraps
	case t.Year() > 2261:
		n = math.MaxInt64
	case t.Year() < 1679:
		n = math.MinInt64
	}
	return binary.BigEndian.AppendUint64(nil, uint64(n)^1<<63) //nolint:gosec // G115: the bits, ordered
}

func endOf(key []byte) time.Time {
	if len(key) != 8 {
		return time.Time{}
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(key)^1<<63)) //nolint:gosec // G115: endKey's bits back
}

// over reports whether the record k, v of d has ended at now.
func (d *tableDef) over(k, v any, now time.Time) bool {
	if d.ends == nil {
		return false
	}
	at := d.ends.at(k, v)
	return !at.IsZero() && !at.After(now)
}

// hides reports whether the row at the stored key rowKey of d has ended. A
// row that is missing or damaged is not hidden: the read that needs it says
// so.
func (r *ReadTx) hides(d *tableDef, k any, rowKey []byte) (bool, error) {
	if d.ends == nil {
		return false, nil
	}
	got, err := r.row(d, rowKey)
	if err != nil || !got.found {
		return false, err
	}
	v, err := d.value(rowKey, got.value, true)
	return err == nil && d.over(k, v, r.now), nil
}

// end removes the ended row k, v of d stored at key, and lets the app add its
// part to the save.
func (tx *Tx) end(d *tableDef, key []byte, k, v any) error {
	before := tx.phys.writes
	defer func() { tx.phys.cleaned += tx.phys.writes - before }()
	w := &rowWrite{tx: tx, d: d, key: key, k: k, delete: true, ends: true}
	if err := w.run(); err != nil {
		return err
	}
	if d.ends.ended == nil {
		return nil
	}
	var err error
	if pe := catch(func() { err = d.ends.ended(tx, k, v) }); pe != nil {
		err = pe
	}
	if err != nil {
		return &CallbackError{Kind: callbackEnded, Name: d.qualified(), Key: tx.read.fingerprint(key), Err: err}
	}
	return nil
}

// endsPerSave bounds how many ended records one save removes, so a writer
// waits for a short one at most.
const endsPerSave = 200

// RemoveEnded removes every record that has ended by now, in small saves. An
// open DB does so by itself; call it where that must not wait, as in a test
// with its own Options.Now.
func (db *DB) RemoveEnded(ctx context.Context) error {
	for more := true; more; {
		if _, due, err := db.nextEnd(ctx); err != nil || !due {
			return err
		}
		if err := db.Update(ctx, func(tx *Tx) (err error) { more, err = tx.removeEnded(); return err }); err != nil {
			return err
		}
	}
	return nil
}

// removeEnded removes up to endsPerSave ended records; more reports that
// others may be left.
func (tx *Tx) removeEnded() (more bool, err error) {
	left := endsPerSave
	for _, d := range tx.read.schema.tables {
		for d.ends != nil {
			if left--; left < 0 { //nolint:gocritic // initClause: counted where it is asked
				return true, nil
			}
			found := false
			err := tx.mutate(func() (err error) { found, err = tx.endFirst(d); return err })
			if err != nil {
				return false, err
			}
			if !found {
				break
			}
		}
	}
	return false, nil
}

// endFirst ends the record of d whose end is the earliest, when it is over.
func (tx *Tx) endFirst(d *tableDef) (bool, error) {
	entries, err := tx.read.entries(d.ends.index)
	if err != nil {
		return false, err
	}
	sk, _ := entries.Cursor().First()
	at, rowKey, ok := splitNonUnique(sk)
	if sk == nil || ok && endOf(at).After(tx.read.now) {
		return false, nil
	}
	corrupt := &CorruptError{Namespace: d.ns.name, Table: d.name, Index: endsIndex, Key: tx.read.fingerprint(rowKey), What: corruptIndexStale}
	if !ok {
		return false, corrupt
	}
	rowKey = bytes.Clone(rowKey)
	k, err := d.parse(bytes.Clone(rowKey))
	if err != nil {
		return false, corrupt
	}
	got, err := tx.read.row(d, rowKey)
	if err != nil {
		return false, err
	}
	v, err := d.value(rowKey, got.value, true)
	if err != nil {
		return false, d.undecodable(rowKey, tx.read.fingerprint(rowKey))
	}
	if !d.over(k, v, tx.read.now) {
		return false, corrupt
	}
	return true, tx.end(d, rowKey, k, v)
}

// nextEnd answers the earliest end of any record, the zero time for none, and
// whether it is over.
func (db *DB) nextEnd(ctx context.Context) (next time.Time, due bool, err error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	err = db.View(ctx, func(r *ReadTx) error {
		for _, d := range db.schema.tables {
			if d.ends == nil {
				continue
			}
			at, fail := engineRead(func() (time.Time, error) {
				entries, missing := r.entries(d.ends.index)
				if missing != nil {
					return time.Time{}, missing
				}
				sk, _ := entries.Cursor().First()
				key, _, _ := splitNonUnique(sk)
				return endOf(key), nil
			})
			if fail != nil {
				return fail
			}
			if !at.IsZero() && (next.IsZero() || at.Before(next)) {
				next = at
			}
		}
		due = !next.IsZero() && !next.After(r.now)
		return nil
	})
	return next, due, err
}

// The cleaner looks for ended records at the next end, but not twice within
// cleanEvery, and at least once a minute, for records written meanwhile and a
// clock that was set.
const (
	cleanEvery  = time.Second
	cleanLatest = time.Minute
)

// cleaner removes ended records until the DB is closed or fenced.
func (db *DB) cleaner() {
	ctx := context.Background()
	for wait := time.Duration(0); ; {
		select {
		case <-db.done:
			return
		case <-time.After(wait):
		}
		wait = cleanLatest
		err := db.RemoveEnded(ctx)
		switch {
		case errors.Is(err, ErrWriteFenced):
			return
		case errors.Is(err, ErrClosed): // closing, which may yet fail
		case err != nil:
			eventEndedLeft.log(db.writer.logger, "error", err.Error())
		default:
			if next, _, err := db.nextEnd(ctx); err == nil && !next.IsZero() {
				wait = min(max(next.Sub(db.clock()), cleanEvery), cleanLatest)
			}
		}
	}
}

// endAtOpen removes what ended before the open, one save of it, so that a
// program that runs for a moment clears up too.
func (db *DB) endAtOpen(ctx context.Context) {
	_, due, err := db.nextEnd(ctx)
	if err == nil && due {
		err = db.Update(ctx, func(tx *Tx) error { _, rerr := tx.removeEnded(); return rerr })
	}
	if err != nil && ctx.Err() == nil {
		eventEndedLeft.log(db.writer.logger, "error", err.Error())
	}
}

// startCleaner starts the cleaner when a table's records can end.
func (db *DB) startCleaner() {
	for _, d := range db.schema.tables {
		if d.ends != nil {
			go db.cleaner()
			return
		}
	}
}

// KeepNewest deletes all rows of t but the n with the highest keys, and
// answers how many: for a log or a history whose keys rise.
func (t *Table[K, V]) KeepNewest(tx *Tx, n int) (int, error) {
	return t.trim(tx, n, math.MaxInt, func(r *ReadTx, fn func(K) (bool, error)) error {
		return t.Scan(r, Range{Reverse: true}, func(k K, _ *V) (bool, error) { return fn(k) })
	})
}

// DeleteBefore deletes up to n rows of ix's table whose index key is below
// before, the lowest first, and answers how many: for a period that a setting
// can change, where DefineEnd's fixed end does not fit. With an answer of n
// call it again, in a save of its own.
func (ix *Index[K, V]) DeleteBefore(tx *Tx, before []byte, n int) (int, error) {
	def := ix.index()
	if def == nil {
		return 0, fmt.Errorf("%w: DeleteBefore of a nil index", ErrMisuse)
	}
	t := &Table[K, V]{def: def.table}
	return t.trim(tx, 0, n, func(r *ReadTx, fn func(K) (bool, error)) error {
		return ix.Scan(r, Range{To: before}, func(h IndexHit[K]) (bool, error) { return fn(h.RowKey) })
	})
}

// trim deletes up to limit rows walk names after the first skip.
func (t *Table[K, V]) trim(tx *Tx, skip, limit int, walk func(r *ReadTx, fn func(K) (bool, error)) error) (int, error) {
	if tx == nil {
		return 0, errTxDone
	}
	if skip < 0 || limit < 1 {
		return 0, fmt.Errorf("%w: a number of rows below its least", ErrMisuse)
	}
	var gone []K
	err := walk(&tx.read, func(k K) (bool, error) {
		if skip > 0 {
			skip--
			return true, nil
		}
		gone = append(gone, k)
		return len(gone) < limit, nil
	})
	deleted := 0
	for _, k := range gone {
		if err != nil {
			break
		}
		var was bool
		if was, err = t.Delete(tx, k); was {
			deleted++
		}
	}
	return deleted, err
}
