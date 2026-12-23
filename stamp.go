package bolttable

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"go.etcd.io/bbolt"
)

// stampKeyName names the record that stores the last commit stamp as a
// big-endian two's-complement int64 of Unix milliseconds.
var stampKeyName = []byte(LibraryStamp)

type lastStamp struct {
	ms int64
	ok bool
}

// A nested bucket counts as absence because bbolt v1.5.1's Bucket.Get
// returns nil for it.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/bucket.go
func readStampRecord(lib *bbolt.Bucket) (last lastStamp, well bool) {
	v := lib.Get(stampKeyName)
	switch {
	case v == nil:
		return lastStamp{}, true
	case len(v) != 8:
		return lastStamp{}, false
	}
	return lastStamp{ms: int64(binary.BigEndian.Uint64(v)), ok: true}, true //nolint:gosec // the record is two's complement
}

// Stamp returns the commit stamp of the physical transaction tx runs in:
// the bound Op's Now in UTC, truncated to the millisecond, or 1 ms above
// the last stamp the file issued when that is not earlier. The first call
// in a physical transaction fixes it; every later call in that transaction
// returns the same value, the other calls of a Batch group included.
// Stamp answers ErrNoOp with no bound Op and ErrSequenceExhausted when the
// last stamp is the largest representable one; each is a fault. The stamp
// is provisional until the transaction commits.
func (tx *Tx) Stamp() (time.Time, error) {
	if tx == nil || !tx.read.state.enter() {
		return time.Time{}, ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return time.Time{}, tx.fault
	}
	p := tx.phys
	if !tx.opBound {
		tx.fault = fmt.Errorf("%w: Stamp", ErrNoOp)
		return time.Time{}, tx.fault
	}
	if !p.stamped {
		ms := tx.op.Now.UnixMilli()
		if p.last != nil && p.last.ok {
			if p.last.ms == math.MaxInt64 {
				tx.fault = fmt.Errorf("%w: the commit stamp is at its largest value", ErrSequenceExhausted)
				return time.Time{}, tx.fault
			}
			ms = max(ms, p.last.ms+1)
		}
		p.stamp, p.stamped = ms, true
	}
	return time.UnixMilli(p.stamp).UTC(), nil
}

// Store the stamp in the rows' transaction and count it before commit
// so a stamp-only Update avoids the no-write rollback.
func (p *physical) writeStamp() error {
	if !p.stamped {
		return nil
	}
	b := binary.BigEndian.AppendUint64(nil, uint64(p.stamp)) //nolint:gosec // the record is two's complement
	return guardFault("stamp", func() error {
		if err := p.tx.Bucket(libraryBucket).Put(stampKeyName, b); err != nil {
			return engineFault("write the stamp record", err)
		}
		p.writes++
		return nil
	})
}

// StampHead returns the last commit stamp the file holds, as this
// transaction's snapshot sees it: the stamp record of the library
// bucket. ok is false when the file has issued no stamp. Every stamp a
// committed row holds in this snapshot is at or below it, and every
// stamp issued after the snapshot is strictly above it. A record that
// is not 8 bytes answers a *CorruptError (CorruptRecord, Record
// LibraryStamp) until a stamped commit rewrites it. It answers
// ErrTxDone after the transaction ended.
// It reads only: it needs no Op.
func (r *ReadTx) StampHead() (head time.Time, ok bool, err error) {
	if !r.state.enter() {
		return time.Time{}, false, ErrTxDone
	}
	defer r.state.exit()
	last, err := guardRead(func() (lastStamp, error) {
		last, well := readStampRecord(r.tx.Bucket(libraryBucket))
		if !well {
			return last, &CorruptError{Namespace: libraryName, Record: LibraryStamp, What: CorruptRecord}
		}
		return last, nil
	})
	if err != nil || !last.ok {
		return time.Time{}, false, err
	}
	return time.UnixMilli(last.ms).UTC(), true, nil
}
