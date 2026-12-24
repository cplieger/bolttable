package bolttable

import (
	"bytes"
	"errors"
	"fmt"

	"go.etcd.io/bbolt"
)

// Scan calls fn for each row in rg, in rg's order, until fn returns false or
// an error, and returns fn's error as is. fn receives the row's key and a
// value decoded into a fresh V, which fn may keep. A key that does not
// parse, a value that does not decode or a nested bucket at a key stops the
// scan with its *CorruptError. When r's context ends, Scan stops within
// 256 rows and answers its error. Inside a write transaction fn may write: the
// scan goes on after the last key it visited, in the transaction's current
// state.
func (t *Table[K, V]) Scan(r *ReadTx, rg Range, fn func(k K, v *V) (bool, error)) error { //nolint:gocritic // hugeParam: the Range and the callback are the exported signature
	if r == nil || !r.state.enter() {
		return errTxDone
	}
	defer r.state.exit()
	d := t.table()
	absent, err := r.admitRead(d, "Scan")
	if err != nil || absent {
		return err
	}
	if fn == nil {
		return fmt.Errorf("%w: Scan of a nil function", ErrMisuse)
	}
	lo, hi := rg.bounds(false)
	return scanRows(&cursor{r: r, lo: lo, hi: hi, reverse: rg.Reverse, bucket: func() (*bbolt.Bucket, error) { return r.rows(d) }}, d, fn)
}

// scanContextRows is how many rows or entries a scan visits between two
// reads of its transaction's context.
const scanContextRows = 256

// scanRows is Scan's walk of d's rows through c.
func scanRows[K, V any](c *cursor, d *tableDef, fn func(k K, v *V) (bool, error)) error {
	for n := 0; ; n++ {
		if err := c.contextEnded(n); err != nil {
			return err
		}
		s, err := c.next()
		if errors.Is(err, errOrder) {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, What: corruptOrder}
		}
		if err != nil || !s.ok {
			return err
		}
		k, err := d.parse(s.key)
		if err != nil {
			return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: c.r.fingerprint(s.key), What: corruptRowKey}
		}
		if s.nested {
			return d.undecodable(s.key, c.r.fingerprint(s.key))
		}
		val, err := d.value(s.key, s.value, true)
		if err != nil {
			return d.undecodable(s.key, c.r.fingerprint(s.key))
		}
		if d.over(k, val, c.r.now) {
			continue
		}
		kk, _ := k.(K)
		pv, _ := val.(*V)
		if more, err := fn(kk, pv); err != nil || !more {
			return err
		}
	}
}

// Scan calls fn for each entry whose index key falls in rg, in index-key order
// and, within a key, row-key order, until fn returns false or an error. It
// never reads rows, so it yields an entry whose row is gone or no longer
// produces it, which Row reports. A damaged entry
// stops the scan with a *CorruptError. Errors, the context and writes in fn follow Table.Scan;
// an fn moving a row's entry ahead in the scan's direction meets it again.
func (ix *Index[K, V]) Scan(r *ReadTx, rg Range, fn func(hit IndexHit[K]) (bool, error)) error { //nolint:gocritic // hugeParam: the Range and the callback are the exported signature
	if r == nil || !r.state.enter() {
		return errTxDone
	}
	defer r.state.exit()
	def := ix.index()
	absent, err := r.admitIndex(def, "Index.Scan")
	if err != nil || absent {
		return err
	}
	if fn == nil {
		return fmt.Errorf("%w: Index.Scan of a nil function", ErrMisuse)
	}
	lo, hi := rg.bounds(!def.unique)
	return scanEntries(&cursor{r: r, lo: lo, hi: hi, reverse: rg.Reverse, bucket: func() (*bbolt.Bucket, error) { return r.entries(def) }}, def, fn)
}

// scanEntries is Index.Scan's walk of def's entries through c.
func scanEntries[K any](c *cursor, def *indexDef, fn func(hit IndexHit[K]) (bool, error)) error {
	for n := 0; ; n++ {
		if err := c.contextEnded(n); err != nil {
			return err
		}
		s, err := c.next()
		if errors.Is(err, errOrder) {
			return &CorruptError{Namespace: def.table.ns.name, Table: def.table.name, Index: def.name, What: corruptOrder}
		}
		if err != nil || !s.ok {
			return err
		}
		if s.nested {
			return &CorruptError{Namespace: def.table.ns.name, Table: def.table.name, Index: def.name, What: corruptIndexEntry}
		}
		hit, err := hitOf[K](c.r, def, s.key, s.value)
		if err != nil {
			return err
		}
		hit.from = c.r.state
		if hidden, err := c.r.hides(def.table, hit.RowKey, def.table.appendKey(hit.RowKey)); err != nil {
			return err
		} else if hidden {
			continue
		}
		if more, err := fn(hit); err != nil || !more {
			return err
		}
	}
}

// cursor walks one bucket's stored keys in [lo, hi), each step under
// engineRead. In a write transaction it seeks again before each step from
// the last key it visited, because bbolt v1.5.1's Cursor must be
// repositioned after its bucket changes and fn may write.
type cursor struct {
	r       *ReadTx
	bucket  func() (*bbolt.Bucket, error)
	b       *bbolt.Bucket
	c       *bbolt.Cursor
	lo, hi  []byte
	last    []byte // nil before the first step: a stored key is never empty
	reverse bool
}

// visit is one stored entry, copied; ok is false past the range's end.
type visit struct {
	key, value []byte
	nested     bool
	ok         bool
}

// contextEnded answers the transaction's context error before the
// first step and after every scanContextRows steps, nil otherwise.
func (s *cursor) contextEnded(n int) error {
	if n%scanContextRows != 0 {
		return nil
	}
	return s.r.ctx.Err()
}

func (s *cursor) next() (visit, error) {
	return engineRead(func() (visit, error) {
		var k, v []byte
		switch {
		case s.c == nil || s.r.tx.Writable():
			b, err := s.bucket()
			if err != nil {
				return visit{}, err
			}
			s.b, s.c = b, b.Cursor()
			k, v = s.seek()
		case s.reverse:
			k, v = s.c.Prev()
		default:
			k, v = s.c.Next()
		}
		if k == nil || (!s.reverse && s.hi != nil && bytes.Compare(k, s.hi) >= 0) || (s.reverse && s.lo != nil && bytes.Compare(k, s.lo) < 0) {
			return visit{}, nil
		}
		if s.last != nil && bytes.Compare(k, s.last) > 0 == s.reverse {
			return visit{}, errOrder // a damaged page: seeking by key would miss what is behind it
		}
		s.last = bytes.Clone(k)
		return visit{key: bytes.Clone(k), value: bytes.Clone(v), nested: nestedAt(s.b, k, v), ok: true}, nil
	})
}

// seek places the cursor at the first key to visit: the range's first
// before any step, else the next one past the last key visited.
func (s *cursor) seek() (key, value []byte) {
	switch {
	case s.last == nil && s.reverse:
		return s.below(s.hi)
	case s.last == nil && s.lo == nil:
		return s.c.First()
	case s.last == nil:
		return s.c.Seek(s.lo)
	case s.reverse:
		return s.below(s.last)
	}
	return s.c.Seek(append(bytes.Clone(s.last), 0))
}

// below places the cursor at the last key under bound, the last key of
// all for a nil bound.
func (s *cursor) below(bound []byte) (key, value []byte) {
	if bound == nil {
		return s.c.Last()
	}
	if k, _ := s.c.Seek(bound); k == nil {
		return s.c.Last()
	}
	return s.c.Prev()
}

var errOrder = errors.New("keys are out of order")
