package bolttable

import (
	"encoding/binary"
	"fmt"
	"math"

	"go.etcd.io/bbolt"
)

// The library bucket's upgrade records (2.15): the last attempt number
// issued, and the retired area that holds moved-out buckets until the
// background deletion removes them.
var (
	attemptsKeyName = []byte("attempts")
	retiredBucket   = []byte("retired")
)

// nextAttempt takes the next attempt number from the attempts record of
// lib, which checkLibrary found absent or 8 bytes wide, and writes it
// back.
func nextAttempt(lib *bbolt.Bucket) (uint64, error) {
	var last uint64
	if b := lib.Get(attemptsKeyName); b != nil {
		last = binary.BigEndian.Uint64(b)
	}
	if last == math.MaxUint64 {
		return 0, fmt.Errorf("%w: the attempt counter", ErrSequenceExhausted)
	}
	if err := lib.Put(attemptsKeyName, binary.BigEndian.AppendUint64(nil, last+1)); err != nil {
		return 0, engineFault("write the attempt counter", err)
	}
	return last + 1, nil
}

// retiredParent answers retired/<attempt>/<namespace ID>/ under lib,
// creating each level it lacks.
func retiredParent(lib *bbolt.Bucket, attempt uint64, ns string) (*bbolt.Bucket, error) {
	b := lib
	for _, name := range [][]byte{retiredBucket, binary.BigEndian.AppendUint64(nil, attempt), []byte(ns)} {
		next, err := b.CreateBucketIfNotExists(name)
		if err != nil {
			return nil, engineFault("create a retired-area bucket", err)
		}
		b = next
	}
	return b, nil
}

// moveBucket moves from's child bucket name, whole, under to. bbolt drops
// every write this transaction made inside the moved bucket before the
// move (TestMoveBucketDropsEarlierWrites), so a caller writes into it
// only afterwards, through to.
func moveBucket(from, to *bbolt.Bucket, name []byte) error {
	if err := from.MoveBucket(name, to); err != nil {
		return fmt.Errorf("%w: move bucket %q: %w", ErrInternal, name, err)
	}
	return nil
}

// moveCleared takes the commit point's attempt number and moves each
// cleared table's whole bucket into retired/<attempt>/<namespace ID>/
// under its table ID, answering each moved rows bucket's sequence by
// table ID.
func (p *plan) moveCleared(tx *bbolt.Tx) (map[string]uint64, error) {
	if len(p.cleared) == 0 {
		return nil, nil
	}
	lib := tx.Bucket(libraryBucket)
	attempt, err := nextAttempt(lib)
	if err != nil {
		return nil, err
	}
	p.attempt = attempt
	seqs := make(map[string]uint64, len(p.cleared))
	for _, ct := range p.cleared {
		nsb := tx.Bucket([]byte(ct.d.ns.id))
		id := []byte(ct.d.id)
		if rb := nsb.Bucket(id).Bucket(rowsBucket); rb != nil {
			seqs[ct.d.id] = rb.Sequence()
		}
		to, err := retiredParent(lib, attempt, ct.d.ns.id)
		if err != nil {
			return nil, err
		}
		if err := moveBucket(nsb, to, id); err != nil {
			return nil, err
		}
	}
	return seqs, nil
}

// recreateCleared gives each cleared table its empty buckets, its rows
// bucket keeping the sequence it had, so no ID the table held is issued
// again.
func (p *plan) recreateCleared(tx *bbolt.Tx, seqs map[string]uint64) error {
	for _, ct := range p.cleared {
		nsb := tx.Bucket([]byte(ct.d.ns.id))
		if err := tableBuckets(nsb, ct.d); err != nil {
			return err
		}
		if err := nsb.Bucket([]byte(ct.d.id)).Bucket(rowsBucket).SetSequence(seqs[ct.d.id]); err != nil {
			return engineFault("set a cleared table's sequence", err)
		}
	}
	return nil
}
