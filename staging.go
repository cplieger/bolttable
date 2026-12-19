package bolttable

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// The library bucket's records of an upgrade in progress: attempt holds
// the number of the attempt whose staging chunks have committed, staging
// their staged buckets under <namespace ID>/<table ID>/, each by its final
// name.
var (
	attemptKeyName = []byte("attempt")
	stagingBucket  = []byte("staging")
)

// A staging chunk reads at most chunkRows source rows and writes at most
// chunkBytes of staged entries, a single larger row alone, so no library
// transaction of an upgrade grows with a table's rows.
const (
	chunkRows  = 10000
	chunkBytes = 8 << 20
)

// stagedTable is one stored table the plan builds structures over, with
// what its staging found.
type stagedTable struct {
	d       *tableDef
	indexes []*indexDef
	damaged DamagedRows
}

// stage builds each structure of p over its table's stored rows in
// staging, one table at a time, in chunks, each its own library write
// transaction; the first takes the attempt number and writes attempt. A
// row that does not parse or decode gives no entries and is counted
// damaged.
func (p *plan) stage(ctx context.Context, h *handle) error {
	n := 0
	for _, t := range p.staged {
		var after []byte
		for done := false; !done; {
			if err := ctx.Err(); err != nil {
				return err
			}
			n++
			var c chunkResult
			if err := libraryTx(h, seam.StepChunk, n, func(ph *physical) (err error) {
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
			after, done = c.last, c.done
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

// chunkResult is what one committed chunk read: the last source key, done
// once the table's rows ended, the damaged rows with their first
// fingerprints, and the attempt number the chunk took, 0 when an earlier
// chunk took it.
type chunkResult struct {
	last    []byte
	keys    []string
	damaged int
	attempt uint64
	done    bool
}

// chunk is one staging chunk of t's structures inside ph: it reads t's
// rows in key order after the key after (from the first when nil) and
// writes their entries into t's staged buckets.
func (p *plan) chunk(ph *physical, t *stagedTable, after []byte) (chunkResult, error) {
	var res chunkResult
	lib := ph.tx.Bucket(libraryBucket)
	if p.attempt == 0 {
		a, err := nextAttempt(lib)
		if err != nil {
			return res, err
		}
		if err := lib.Put(attemptKeyName, binary.BigEndian.AppendUint64(nil, a)); err != nil {
			return res, engineFault("write the attempt record", err)
		}
		res.attempt, ph.writes = a, ph.writes+2
	}
	staged, err := stagedBuckets(lib, t)
	if err != nil {
		return res, err
	}
	ph.writes++
	fp := fileKey(ph.tx)
	cur := tableBucket(ph.tx, t.d).Bucket(rowsBucket).Cursor()
	k, v := cur.First()
	if after != nil {
		if k, v = cur.Seek(after); k != nil && bytes.Equal(k, after) {
			k, v = cur.Next()
		}
	}
	rows, size := 0, 0
	for ; k != nil && rows < chunkRows && size < chunkBytes; k, v = cur.Next() {
		rows++
		res.last = bytes.Clone(k)
		n, ok, err := t.stageRow(staged, res.last, v, func() string { return fp.of(res.last) })
		if err != nil {
			return res, err
		}
		if !ok {
			res.damaged++
			res.keys = appendKey(res.keys, fp.of(res.last))
		}
		size += n
		ph.writes += n
	}
	res.done = k == nil
	return res, nil
}

// stagedBuckets answers each of t's staged buckets in its order, creating
// staging/<namespace ID>/<table ID>/<name> where the chunk is the first.
func stagedBuckets(lib *bbolt.Bucket, t *stagedTable) ([]*bbolt.Bucket, error) {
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

// stageRow writes the entries of the stored row key, value into each of
// t's staged buckets and answers the bytes written; ok is false, with
// nothing written, for a row whose key does not parse or whose value does
// not decode, or a nested bucket at the key. A declared function's
// failure, or an entry the store cannot hold, refuses the open.
func (t *stagedTable) stageRow(staged []*bbolt.Bucket, key, value []byte, fp func() string) (n int, ok bool, err error) {
	d := t.d
	if value == nil {
		return 0, false, nil
	}
	ck, err := d.parse(bytes.Clone(key))
	if err != nil {
		return 0, false, nil
	}
	cv, err := d.readDerived(bytes.Clone(d.headerPrefix(value)), true)
	if err != nil {
		return 0, false, nil
	}
	for i, ix := range t.indexes {
		entries, err := ix.entriesOf(ck, cv, key, fp)
		if err != nil {
			return 0, false, d.stagingRefusal(ix, fp(), err)
		}
		for _, e := range entries {
			sk, sv := ix.storedKey(e.Key, key), ix.storedValue(e.Value, key)
			if err := staged[i].Put(sk, sv); err != nil {
				return 0, false, engineFault("write a staged entry", err)
			}
			n += len(sk) + len(sv)
		}
	}
	return n, true, nil
}

// stagingRefusal is the open's refusal of a structure of d whose function
// failed on the row with fingerprint key, or gave an entry the store cannot
// hold: a *ContractError with one callback finding, whose Unwrap answers
// the *CallbackError.
func (d *tableDef) stagingRefusal(ix *indexDef, key string, err error) error {
	cbe, ok := errors.AsType[*CallbackError](err)
	if !ok {
		cbe = &CallbackError{Kind: CallbackIndex, Name: ix.qualified(), Key: key, Err: err}
	}
	f := newFinding(FindingCallback, d.derivedPiece(derivedID{kind: ix.kind(), name: ix.name, revision: ix.revision}))
	f.keys = []string{key}
	r := renderer{s: d.ns.schema}
	return &ContractError{cause: cbe, Differences: []Difference{{Namespace: d.ns.id, Table: d.id, Name: d.name, Findings: r.publishAll([]finding{f})}}}
}

// retireAttempt is step 2 of the upgrade at open: in one library write
// transaction it moves an earlier attempt's staging bucket whole into
// retired/<attempt>/ under its own name and deletes attempt. A file with no
// attempt writes nothing.
func retireAttempt(h *handle) error {
	return libraryTx(h, seam.StepRetireAttempt, 0, func(ph *physical) error {
		lib := ph.tx.Bucket(libraryBucket)
		a := lib.Get(attemptKeyName)
		if a == nil {
			return nil
		}
		if lib.Bucket(stagingBucket) != nil {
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
}

// libraryTx runs write in one library write transaction of h and commits
// it, asking the test fault at step's n-th run before the commit; a write
// that changes nothing commits nothing.
func libraryTx(h *handle, step uint8, n int, write func(ph *physical) error) (err error) {
	ph, err := h.beginWrite()
	if err != nil {
		return err
	}
	defer func() {
		ph.rollback()
		err = ph.answer(err)
	}()
	if err := guardFault("upgrade", func() error { return write(ph) }); err != nil {
		return err
	}
	if err := h.ws.upgradeFault(step, n); err != nil {
		return err
	}
	return h.commit(ph, true)
}

// upgradeFault asks the test fault at step's n-th run; nil outside tests.
func (ws *writeState) upgradeFault(step uint8, n int) error {
	if ws.faults.Upgrade == nil {
		return nil
	}
	return ws.faults.Upgrade(step, n)
}

// moveStaged moves each staged bucket of p from staging into its live
// table bucket under its own name, a bucket already standing at that name
// moved first into retired/<attempt>/<namespace ID>/<table ID>/.
func (p *plan) moveStaged(tx *bbolt.Tx) error {
	lib := tx.Bucket(libraryBucket)
	for _, t := range p.staged {
		from := lib.Bucket(stagingBucket).Bucket([]byte(t.d.ns.id)).Bucket([]byte(t.d.id))
		to := tableBucket(tx, t.d)
		for _, ix := range t.indexes {
			if to.Bucket(ix.bucket) != nil {
				out, err := retiredParent(lib, p.attempt, t.d.ns.id, t.d.id)
				if err != nil {
					return err
				}
				if err := moveBucket(to, out, ix.bucket); err != nil {
					return err
				}
			}
			if err := moveBucket(from, to, ix.bucket); err != nil {
				return err
			}
		}
	}
	return nil
}

// endAttempt is the commit point's clean-up: attempt and the staging
// bucket, holding only the empty buckets its moves left, are deleted.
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
