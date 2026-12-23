package bolttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// The library bucket's records of an upgrade in progress: attempt holds
// the number of the attempt whose staging chunks have committed, staging
// their staged buckets under <namespace ID>/<table ID>/, each by its final
// name.
var (
	attemptKeyName = []byte(LibraryAttempt)
	stagingBucket  = []byte(LibraryStaging)
)

// A staging chunk reads at most chunkRows source rows and writes at most
// chunkBytes of staged entries, a single larger row alone, so no library
// transaction of an upgrade grows with a table's rows.
const (
	chunkRows  = 10000
	chunkBytes = 8 << 20
)

// sums[i] accumulates counters[i]'s total across successful chunks.
// Keep them aligned so publication writes each total to the right counter.
type stagedTable struct {
	d        *tableDef
	indexes  []*indexDef
	counters []*counterDef
	sums     []wide
	damaged  DamagedRows
}

func (t *stagedTable) ids() []derivedID {
	out := make([]derivedID, 0, len(t.indexes)+len(t.counters))
	for _, ix := range t.indexes {
		out = append(out, ix.id())
	}
	for _, ct := range t.counters {
		out = append(out, ct.id())
	}
	return out
}

func stagedTables(builds []*indexDef, counts []*counterDef) []*stagedTable {
	var out []*stagedTable
	of := func(d *tableDef) *stagedTable {
		i := slices.IndexFunc(out, func(t *stagedTable) bool { return t.d == d })
		if i < 0 {
			out, i = append(out, &stagedTable{d: d}), len(out)
		}
		return out[i]
	}
	for _, ix := range builds {
		t := of(ix.table)
		t.indexes = append(t.indexes, ix)
	}
	for _, ct := range counts {
		t := of(ct.table)
		t.counters, t.sums = append(t.counters, ct), append(t.sums, wide{})
	}
	return out
}

// Staging rescans each staged table and replaces its decode-pass damage
// counts so a damaged row is reported only once.
func (p *plan) stage(ctx context.Context, u *upgrading) error {
	n := 0
	for _, t := range p.staged {
		if err := p.stageTable(ctx, u, t, &n); err != nil {
			return err
		}
	}
	p.damaged = slices.DeleteFunc(p.damaged, func(dr DamagedRows) bool {
		return slices.ContainsFunc(p.staged, func(t *stagedTable) bool { return t.d.id == dr.Table })
	})
	for _, t := range p.staged {
		if t.damaged.Count > 0 {
			t.damaged.Namespace, t.damaged.Table = t.d.ns.id, t.d.id
			p.damaged = append(p.damaged, t.damaged)
		}
	}
	return nil
}

// Check each counter's range after all chunks so a later chunk can bring
// an intermediate sum back into int64 range.
func (p *plan) stageTable(ctx context.Context, u *upgrading, t *stagedTable, n *int) error {
	var after []byte
	for done := false; !done; {
		*n++
		var c chunkResult
		if err := u.tx(ctx, seam.StepChunk, *n, func(ph *physical) (err error) {
			c, err = p.chunk(ph, t, after)
			return err
		}); err != nil {
			return err
		}
		if p.attempt == 0 {
			p.attempt = c.attempt
		}
		t.damaged.Count += c.damaged
		for _, k := range c.keys {
			t.damaged.Keys = appendKey(t.damaged.Keys, k)
		}
		for i := range t.sums {
			t.sums[i].addWide(c.sums[i])
		}
		after, done = c.last, c.done
	}
	for i, ct := range t.counters {
		if _, ok := t.sums[i].total(0); !ok {
			cbe := &CallbackError{Kind: CallbackCounter, Name: ct.qualified(), Err: fmt.Errorf("%w: counter %s", ErrCounterRange, ct.qualified())}
			return t.d.stagingRefusal(ct.id(), cbe).err
		}
	}
	return nil
}

type chunkResult struct {
	last    []byte
	keys    []string
	sums    []wide
	damaged int
	attempt uint64
	done    bool
}

// A row deferred by the byte cap contributes only when a chunk accepts it,
// even if both chunks run its callbacks.
func (p *plan) chunk(ph *physical, t *stagedTable, after []byte) (chunkResult, error) {
	res := chunkResult{sums: make([]wide, len(t.counters))}
	lib := ph.tx.Bucket(libraryBucket)
	// Write the attempt record with the first staging chunk so recovery
	// can find every committed staging bucket.
	if p.attempt == 0 {
		a, err := beginAttempt(ph, lib)
		if err != nil {
			return res, err
		}
		res.attempt = a
	}
	staged, err := stagedBuckets(ph, lib, t, after == nil)
	if err != nil {
		return res, err
	}
	fp := fileKey(ph.tx)
	cur := tableBucket(ph.tx, t.d).Bucket(rowsBucket).Cursor()
	k, v := resume(cur, after)
	for rows, size := 0, 0; k != nil && rows < chunkRows && size < chunkBytes; k, v = cur.Next() {
		key := bytes.Clone(k)
		entries, weights, ok, err := t.rowEntries(key, v, func() string { return fp.of(key) })
		if err != nil {
			return res, err
		}
		n := entries.size()
		if rows > 0 && size+n > chunkBytes {
			break
		}
		if err := entries.write(staged); err != nil {
			return res, err
		}
		res.take(key, weights, ok, fp)
		rows, size = rows+1, size+n
		ph.writes += len(entries)
	}
	res.done = k == nil
	return res, nil
}

func (res *chunkResult) take(key []byte, weights []int64, ok bool, fp fingerprintKey) {
	for i, w := range weights {
		res.sums[i].add(w)
	}
	if !ok {
		res.damaged++
		res.keys = appendKey(res.keys, fp.of(key))
	}
	res.last = key
}

func beginAttempt(ph *physical, lib *bbolt.Bucket) (uint64, error) {
	a, err := nextAttempt(lib)
	if err != nil {
		return 0, err
	}
	if err := lib.Put(attemptKeyName, binary.BigEndian.AppendUint64(nil, a)); err != nil {
		return 0, engineFault("write the attempt record", err)
	}
	ph.writes += 2
	return a, nil
}

func resume(cur *bbolt.Cursor, after []byte) (k, v []byte) {
	if after == nil {
		return cur.First()
	}
	if k, v = cur.Seek(after); k != nil && bytes.Equal(k, after) {
		return cur.Next()
	}
	return k, v
}

func stagedBuckets(ph *physical, lib *bbolt.Bucket, t *stagedTable, first bool) ([]*bbolt.Bucket, error) {
	if len(t.indexes) == 0 {
		return nil, nil
	}
	// Count bucket creation so an empty first chunk still commits the
	// buckets that publication needs.
	if first {
		ph.writes += 1 + len(t.indexes)
	}
	b := lib
	for _, name := range [][]byte{stagingBucket, []byte(t.d.ns.id), []byte(t.d.id)} {
		next, err := b.CreateBucketIfNotExists(name)
		if err != nil {
			return nil, engineFault("create a staging bucket", err)
		}
		b = next
	}
	out := make([]*bbolt.Bucket, len(t.indexes))
	for i, ix := range t.indexes {
		sb, err := b.CreateBucketIfNotExists(ix.bucket)
		if err != nil {
			return nil, engineFault("create a staged bucket", err)
		}
		out[i] = sb
	}
	return out, nil
}

type stagedEntry struct {
	key, value []byte
	i          int
}

type stagedEntries []stagedEntry

func (es stagedEntries) size() (n int) {
	for _, e := range es {
		n += len(e.key) + len(e.value)
	}
	return n
}

func (es stagedEntries) write(staged []*bbolt.Bucket) error {
	for _, e := range es {
		if err := staged[e.i].Put(e.key, e.value); err != nil {
			return engineFault("write a staged entry", err)
		}
	}
	return nil
}

func (t *stagedTable) rowEntries(key, value []byte, fp func() string) (out stagedEntries, weights []int64, ok bool, err error) {
	d := t.d
	// For a present key, [bbolt.Cursor] uses nil to mark a nested bucket.
	if value == nil {
		return nil, nil, false, nil
	}
	ck, perr := d.parse(bytes.Clone(key))
	if perr != nil {
		return nil, nil, false, nil
	}
	cv, derr := d.readDerived(bytes.Clone(d.headerPrefix(value)), true)
	if derr != nil {
		return nil, nil, false, nil
	}
	for i, ix := range t.indexes {
		entries, eerr := ix.entriesOf(ck, cv, key, fp)
		if eerr != nil {
			return nil, nil, false, d.stagingRefusal(ix.id(), callbackOf(eerr, func() *CallbackError {
				return &CallbackError{Kind: CallbackIndex, Name: ix.qualified(), Key: fp(), Err: eerr}
			}))
		}
		for _, e := range entries {
			out = append(out, stagedEntry{key: ix.storedKey(e.Key, key), value: ix.storedValue(e.Value, key), i: i})
		}
	}
	weights = make([]int64, len(t.counters))
	for i, ct := range t.counters {
		w, werr := ct.weightOf(ck, cv, fp)
		if werr != nil {
			return nil, nil, false, d.stagingRefusal(ct.id(), callbackOf(werr, func() *CallbackError {
				return &CallbackError{Kind: CallbackCounter, Name: ct.qualified(), Key: fp(), Err: werr}
			}))
		}
		weights[i] = w
	}
	return out, weights, true, nil
}

// Preserve an existing CallbackError so staging keeps its callback
// identity and row fingerprint.
func callbackOf(err error, wrap func() *CallbackError) *CallbackError {
	if cbe, ok := err.(*CallbackError); ok { //nolint:errorlint // a function's run answers its own *CallbackError, never one wrapped
		return cbe
	}
	return wrap()
}

func (d *tableDef) stagingRefusal(id derivedID, cbe *CallbackError) refusedError {
	f := newFinding(FindingCallback, d.derivedPiece(id))
	if cbe.Key != "" {
		f.keys = []string{cbe.Key}
	}
	r := renderer{s: d.ns.schema}
	return refusedError{&ContractError{cause: cbe, Differences: []Difference{{Namespace: d.ns.id, Table: d.id, Name: d.name, Findings: r.publishAll([]finding{f})}}}}
}

// halt: a simulated crash or a fenced commit outcome, after which the
// open writes nothing more on its engine (opening.upgrade). See
// opening.planningRead for close-error handling when unknown is set.
type upgrading struct {
	h       *handle
	halt    bool
	unknown bool
}

// Move staging and clear attempt atomically to avoid orphaning staging.
// Use a separate context so retirement can run after cancellation.
func (u *upgrading) retire() (bool, error) {
	moved := false
	err := u.tx(context.Background(), seam.StepRetireAttempt, 0, func(ph *physical) error {
		lib := ph.tx.Bucket(libraryBucket)
		a := lib.Get(attemptKeyName)
		if a == nil {
			return nil
		}
		moved = lib.Bucket(stagingBucket) != nil
		if moved {
			to, err := retiredParent(lib, binary.BigEndian.Uint64(a))
			if err != nil {
				return err
			}
			if err := moveBucket(lib, to, stagingBucket); err != nil {
				return err
			}
		}
		if err := lib.Delete(attemptKeyName); err != nil {
			return engineFault("delete the attempt record", err)
		}
		ph.writes += 2
		return nil
	})
	return moved && err == nil, err
}

// Only tx's own context checks classify an error as cancellation.
func (u *upgrading) tx(ctx context.Context, step uint8, n int, write func(ph *physical) error) (err error) {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	ph, berr := u.h.beginWrite(u.h.ws.abandonTx)
	if berr != nil {
		return opFailed.answer(berr, nil)
	}
	how := opFailed
	defer func() {
		ph.rollback()
		err = how.answer(err, ph.rolled)
	}()
	if werr := guardFault("upgrade", func() error { return write(ph) }); werr != nil {
		if r, ok := werr.(refusedError); ok {
			how = opRefused
			return r.err
		}
		return werr
	}
	if ferr := u.fault(step, n); ferr != nil {
		return ferr
	}
	if cerr := ctx.Err(); cerr != nil {
		how = opCancelled
		return cerr
	}
	u.h.commit(ph, true)
	u.halt = u.halt || ph.res.fences()
	u.unknown = u.unknown || ph.res.state == commitUnknown
	return ph.res.err
}

type outcome uint8

const (
	opFailed outcome = iota
	opCancelled
	opRefused
)

// Preserve a cancellation or refusal when rollback adds its own failure.
func (o outcome) answer(err error, rolled *PanicError) error {
	switch {
	case err == nil && rolled == nil:
		return nil
	case o != opFailed && rolled == nil:
		return err
	case o != opFailed:
		return errors.Join(err, fmt.Errorf("%w: %w", ErrUpgrade, rolled))
	case rolled != nil:
		err = errors.Join(err, rolled)
	}
	return fmt.Errorf("%w: %w", ErrUpgrade, err)
}

// refusedError carries a declaration's refusal out of staging's write,
// so the transaction answers its *ContractError as refused.
type refusedError struct{ err *ContractError }

func (r refusedError) Error() string { return r.err.Error() }

func (u *upgrading) fault(step uint8, n int) error {
	err := u.h.ws.upgradeFault(step, n)
	if err == seam.ErrCrash { //nolint:errorlint // the kit's crash signal is the sentinel itself, never one wrapped
		u.halt = true
	}
	return err
}

func (ws *writeState) upgradeFault(step uint8, n int) error {
	if ws.faults.Upgrade == nil {
		return nil
	}
	return ws.faults.Upgrade(step, n)
}

func (p *plan) moveStaged(tx *bbolt.Tx) error {
	lib := tx.Bucket(libraryBucket)
	for _, t := range p.staged {
		if len(t.indexes) == 0 {
			continue
		}
		from := lib.Bucket(stagingBucket).Bucket([]byte(t.d.ns.id)).Bucket([]byte(t.d.id))
		for _, ix := range t.indexes {
			if err := p.moveIn(lib, from, tableBucket(tx, t.d), t.d, ix.bucket); err != nil {
				return err
			}
		}
	}
	return nil
}

// Retire the old bucket first to free the live name for the replacement.
func (p *plan) moveIn(lib, from, to *bbolt.Bucket, d *tableDef, name []byte) error {
	if to.Bucket(name) != nil {
		out, err := retiredParent(lib, p.attempt, d.ns.id, d.id)
		if err != nil {
			return err
		}
		if err := moveBucket(to, out, name); err != nil {
			return err
		}
	}
	return moveBucket(from, to, name)
}

type droppedStructure struct {
	d  *tableDef
	id derivedID
}

func (p *plan) moveDropped(tx *bbolt.Tx) error {
	lib := tx.Bucket(libraryBucket)
	for _, ds := range p.dropped {
		name := []byte("i:" + ds.id.name)
		tb := tableBucket(tx, ds.d)
		if ds.id.kind == 'c' || tb.Bucket(name) == nil {
			continue
		}
		out, err := retiredParent(lib, p.attempt, ds.d.ns.id, ds.d.id)
		if err != nil {
			return err
		}
		if err := moveBucket(tb, out, name); err != nil {
			return err
		}
	}
	return nil
}

func (p *plan) writeCounters(ph *physical) error {
	for _, t := range p.staged {
		if err := t.writeSums(ph); err != nil {
			return err
		}
	}
	for _, ds := range p.dropped {
		if err := ds.dropCounter(ph); err != nil {
			return err
		}
	}
	return nil
}

// A staged sum omits damaged rows, so mark the counter as drifted when
// staging skipped any.
func (t *stagedTable) writeSums(ph *physical) error {
	if len(t.counters) == 0 {
		return nil
	}
	cb, err := tableBucket(ph.tx, t.d).CreateBucketIfNotExists(countersBucket)
	if err != nil {
		return engineFault("create a counters bucket", err)
	}
	damaged := t.damaged.Count > 0
	for i, ct := range t.counters {
		total, _ := t.sums[i].total(0)
		if err = cb.Put([]byte(ct.name), binary.BigEndian.AppendUint64(nil, uint64(total))); err != nil { //nolint:gosec // G115: a total is stored as an int64's two's complement bits
			return engineFault("write a counter total", err)
		}
		if damaged {
			err = cb.Put(ct.flagKey(), []byte{})
		} else {
			err = cb.Delete(ct.flagKey())
		}
		if err != nil {
			return engineFault("write a drift flag", err)
		}
		ph.writes += 2
	}
	if damaged {
		ph.flag(t.d.id, "upgrade_damaged")
	}
	return nil
}

func (ds droppedStructure) dropCounter(ph *physical) error {
	tb := tableBucket(ph.tx, ds.d)
	cb := tb.Bucket(countersBucket)
	if ds.id.kind != 'c' || cb == nil {
		return nil
	}
	for _, k := range [][]byte{[]byte(ds.id.name), counterFlagKey(ds.id.name)} {
		if err := cb.Delete(k); err != nil {
			return engineFault("delete a counter record", err)
		}
	}
	ph.writes += 2
	if len(ds.d.counters) == 0 { // Create makes no counters bucket for a table that declares no counter
		if err := tb.DeleteBucket(countersBucket); err != nil {
			return engineFault("delete a counters bucket", err)
		}
	}
	return nil
}

// Clear attempt and staging after the moves, in the publishing
// transaction, so a crash cannot leave a published attempt active.
func endAttempt(lib *bbolt.Bucket) error {
	if lib.Get(attemptKeyName) != nil {
		if err := lib.Delete(attemptKeyName); err != nil {
			return engineFault("delete the attempt record", err)
		}
	}
	if lib.Bucket(stagingBucket) != nil {
		if err := lib.DeleteBucket(stagingBucket); err != nil {
			return engineFault("delete the staging bucket", err)
		}
	}
	return nil
}
