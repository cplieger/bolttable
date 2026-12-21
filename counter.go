package bolttable

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math/bits"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// countersBucket is a table's counters bucket: one key per counter name,
// its 8-byte big-endian total, and c:<name>, the counter's drift flag.
var countersBucket = []byte("c")

// CounterOptions configures a counter.
type CounterOptions struct {
	Revision string // never empty; changes whenever weight changes what it returns for a stored row
}

// Counter is a declared counter of a table whose keys are K and values V.
type Counter[K, V any] struct{ def *counterDef }

// counterDef is a counter's declaration, shared by every open of its
// schema.
type counterDef struct {
	table    *tableDef
	fn       func(k, v any) (int64, error) // the declared function over K and *V
	name     string
	revision string
	onHeader bool // a header variant: fn reads a Blobs row's BlobHeader
}

func (c *counterDef) qualified() string { return qualified(c.table.ns.name, c.table.name, c.name) }

// DefineCounter declares a counter whose total is the sum of weight over
// the table's rows. A total may be negative. name follows the ID
// character rules and is unique among t's counters. It answers ErrMisuse,
// naming the counter and the rule, for a nil table or function, a name
// outside the rules or taken, a Revision outside the declared-revision
// rules, an empty Revision (the message carries a fresh random one to
// paste), or a sealed schema.
func DefineCounter[K, V any](t *Table[K, V], name string, o CounterOptions,
	weight func(k K, v *V) (int64, error),
) (*Counter[K, V], error) {
	return defineCounter(t, name, o, false, weight == nil, func(k, v any) (int64, error) {
		kk, _ := k.(K)
		vv, _ := v.(*V)
		return weight(kk, vv)
	})
}

// defineCounter declares a counter whose function fn takes what
// defineIndex's does.
func defineCounter[K, V any](t *Table[K, V], name string, o CounterOptions, onHeader, nilFn bool, fn func(k, v any) (int64, error)) (*Counter[K, V], error) {
	d := t.table()
	if d == nil {
		return nil, fmt.Errorf("%w: counter %q: the table is nil or was not made by DefineTable", ErrMisuse, name)
	}
	s := d.ns.schema
	if err := s.refuse(nil); err != nil {
		return nil, err
	}
	if r := d.checkCounter(name, o.Revision, nilFn); r != "" {
		return nil, s.refuse(fmt.Errorf("%w: counter %q of table %q: %s", ErrMisuse, name, d.id, r))
	}
	c := &counterDef{table: d, name: name, revision: o.Revision, fn: fn, onHeader: onHeader}
	d.counters = append(d.counters, c)
	return &Counter[K, V]{def: c}, nil
}

func (d *tableDef) checkCounter(name, revision string, nilFn bool) string {
	switch {
	case d.ns.schema.sealed.Load():
		return errSealed
	case nilFn:
		return "the weight function is nil"
	case !validID(name):
		return "a name " + idChars
	case slices.ContainsFunc(d.counters, func(c *counterDef) bool { return c.name == name }):
		return "the name is taken by another counter of the table"
	}
	return persistedRevision(revision, "CounterOptions")
}

// persistedRevision answers what is wrong with a persisted callback's
// revision: an empty one carries a fresh random revision to declare.
func persistedRevision(revision, options string) string {
	if revision == "" {
		return fmt.Sprintf("a persisted callback's revision is never empty; declare a new one, such as %s{Revision: %q}", options, rand.Text()[:16])
	}
	if r := checkRevision(revision); r != "" {
		return fmt.Sprintf("revision %q: %s", revision, r)
	}
	return ""
}

// Total returns the counter's total in r's snapshot. While the counter's
// drift flag is set, it sums the weights of the table's rows instead of
// reading the stored total, and answers a row's *CorruptError, a weight's
// *CallbackError or ErrCounterRange rather than a partial sum. A stored
// total read that is missing or not 8 bytes answers a *CorruptError
// CorruptTotal naming the counter, and a missing counters bucket one with
// CorruptMissing.
func (c *Counter[K, V]) Total(r *ReadTx) (int64, error) {
	if r == nil || !r.state.enter() {
		return 0, ErrTxDone
	}
	defer r.state.exit()
	var d *counterDef
	if c != nil {
		d = c.def
	}
	if d == nil || d.table.ns.schema != r.schema {
		return 0, fmt.Errorf("%w: Total of a counter of another schema (%s)", ErrMisuse, c.name())
	}
	absent, err := r.admitRead(d.table, "Total")
	if err == nil && !absent && r.gate != nil {
		err = r.gate.counter(d)
	}
	if err != nil || absent {
		return 0, err
	}
	type read struct {
		total   int64
		flagged bool
	}
	got, err := engineRead(func() (read, error) {
		tb := tableBucket(r.tx, d.table)
		if tb == nil {
			return read{}, &CorruptError{Namespace: d.table.ns.name, Table: d.table.name, What: CorruptMissing}
		}
		cb := tb.Bucket(countersBucket)
		if d.flagged(cb) {
			return read{flagged: true}, nil
		}
		total, serr := d.stored(cb)
		return read{total: total}, serr
	})
	if err != nil || !got.flagged {
		return got.total, err
	}
	return d.sumRows(r)
}

// flagKey is the counter's drift flag in its table's counters bucket,
// empty-valued and present only while set.
func (c *counterDef) flagKey() []byte { return counterFlagKey(c.name) }

// counterFlagKey is the drift flag of the counter named name. A counter
// name holds no ':', so it never equals a total's key.
func counterFlagKey(name string) []byte { return []byte("c:" + name) }

// id is the counter's identity in its table's manifest entry.
func (c *counterDef) id() derivedID { return derivedID{kind: 'c', name: c.name, revision: c.revision} }

// flagged reports whether c's drift flag is set in its counters bucket cb.
func (c *counterDef) flagged(cb *bbolt.Bucket) bool {
	if cb == nil {
		return false
	}
	_, ok := seekExact(cb, c.flagKey())
	return ok
}

// sumRows answers the exact sum of c's weights over the rows of its
// table in r, each key parsed and value decoded afresh outside the engine
// read.
func (c *counterDef) sumRows(r *ReadTx) (int64, error) {
	d := c.table
	var sum wide
	cur := &cursor{r: r, header: d.blobs, bucket: func() (*bbolt.Bucket, error) { return r.rows(d) }}
	for {
		s, err := cur.next()
		if err != nil {
			return 0, err
		}
		if !s.ok {
			break
		}
		fp := func() string { return r.fingerprint(s.key) }
		key, err := d.parse(s.key)
		if err != nil {
			return 0, &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp(), What: CorruptRowKey}
		}
		val, err := d.readDerived(s.value, true)
		if err != nil || s.nested {
			return 0, d.undecodable(s.key, fp())
		}
		w, err := c.weightOf(key, val, fp)
		if err != nil {
			return 0, err
		}
		sum.add(w)
	}
	total, ok := sum.total(0)
	if !ok {
		return 0, fmt.Errorf("%w: counter %s", ErrCounterRange, c.qualified())
	}
	return total, nil
}

func (c *Counter[K, V]) name() string {
	if c == nil || c.def == nil {
		return "a nil counter"
	}
	return c.def.qualified()
}

// stored reads the counter's total from its table's counters bucket cb.
func (c *counterDef) stored(cb *bbolt.Bucket) (int64, error) {
	corrupt := func(what CorruptWhat) error {
		return &CorruptError{Namespace: c.table.ns.name, Table: c.table.name, Index: c.name, What: what}
	}
	if cb == nil {
		return 0, corrupt(CorruptMissing)
	}
	v := cb.Get([]byte(c.name))
	if len(v) != 8 {
		return 0, corrupt(CorruptTotal)
	}
	return int64(binary.BigEndian.Uint64(v)), nil //nolint:gosec // G115: a total is stored as an int64's two's complement bits
}

// weightOf runs c's function over one row under a recover; an error or a
// panic answers a *CallbackError of kind counter.
func (c *counterDef) weightOf(k, v any, fp func() string) (int64, error) {
	var w int64
	var err error
	if pe := catch(func() { w, err = c.fn(k, v) }); pe != nil {
		err = pe
	}
	if err != nil {
		return 0, &CallbackError{Kind: CallbackCounter, Name: c.qualified(), Key: fp(), Err: err}
	}
	return w, nil
}

// wide is a two-word signed accumulator: deltas sum exactly, and only the
// final total is range-checked into int64. overflow is set once a sum
// leaves 128 bits, which no closure of fewer than 2^63 rows reaches.
type wide struct {
	hi       uint64
	lo       uint64
	overflow bool
}

func (a *wide) add(w int64) {
	lo, carry := bits.Add64(a.lo, uint64(w), 0)     //nolint:gosec // G115: two's complement on purpose
	hi, _ := bits.Add64(a.hi, uint64(w>>63), carry) //nolint:gosec // G115: the sign extension of w
	a.check(a.hi, uint64(w>>63), hi)                //nolint:gosec // G115: the sign extension of w
	a.hi, a.lo = hi, lo
}

func (a *wide) sub(w int64) {
	lo, borrow := bits.Sub64(a.lo, uint64(w), 0)     //nolint:gosec // G115: two's complement on purpose
	hi, _ := bits.Sub64(a.hi, uint64(w>>63), borrow) //nolint:gosec // G115: the sign extension of w
	a.check(a.hi, ^uint64(w>>63), hi)                //nolint:gosec // G115: the sign extension of w, negated
	a.hi, a.lo = hi, lo
}

// check sets overflow when x and y, the high words' operands, share a
// sign the result's high word does not.
func (a *wide) check(x, y, result uint64) {
	if (x^y)>>63 == 0 && (x^result)>>63 == 1 {
		a.overflow = true
	}
}

// addWide adds b's sum to a's, exactly.
func (a *wide) addWide(b wide) {
	lo, carry := bits.Add64(a.lo, b.lo, 0)
	hi, _ := bits.Add64(a.hi, b.hi, carry)
	a.check(a.hi, b.hi, hi)
	a.hi, a.lo = hi, lo
	a.overflow = a.overflow || b.overflow
}

func (a *wide) zero() bool { return a.hi == 0 && a.lo == 0 && !a.overflow }

// total answers stored plus the accumulated delta, ok false when it
// leaves int64.
func (a *wide) total(stored int64) (int64, bool) {
	sum := *a
	sum.add(stored)
	if sum.overflow || sum.hi != uint64(int64(sum.lo)>>63) { //nolint:gosec // G115: the low word's sign extension
		return 0, false
	}
	return int64(sum.lo), true //nolint:gosec // G115: in range, checked above
}

// skipDeleteTotals, a test seam zero outside tests, makes the next that
// many row deletes write no counter total.
var skipDeleteTotals int

func init() {
	seam.DescribeCounter = func(c any) (seam.Declaration, bool) {
		d, ok := c.(interface {
			declaration() (seam.Declaration, bool)
		})
		if !ok {
			return seam.Declaration{}, false
		}
		return d.declaration()
	}
}

func (c *Counter[K, V]) declaration() (seam.Declaration, bool) {
	if c == nil || c.def == nil {
		return seam.Declaration{}, false
	}
	d := c.def
	return seam.Declaration{
		Schema: d.table.ns.schema, Table: &Table[K, V]{def: d.table}, Key: d.table.appendKey,
		Name: d.qualified(), Revision: d.revision,
	}, true
}
