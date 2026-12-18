package bolttable

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"time"

	"go.etcd.io/bbolt"
)

// stampKeyName is the library bucket's stamp record: the last commit
// stamp in Unix milliseconds, a big-endian two's-complement int64.
var stampKeyName = []byte("stamp")

// lastStamp is an open's last commit stamp, ok false when the file has
// issued none or its record is not 8 bytes. The writer guards it.
type lastStamp struct {
	ms int64
	ok bool
}

// readStampRecord decodes lib's stamp record; well is false for a record
// present but not 8 bytes.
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

// openStamp is a writable open's read of the stamp record at its planning
// step: a record that is not 8 bytes is logged and held as absent, so the
// next stamped commit replaces it and stamped writes never stop on it.
func openStamp(tx *bbolt.Tx, l *slog.Logger) lastStamp {
	last, well := readStampRecord(tx.Bucket(libraryBucket))
	if !well {
		eventStampRecordReplaced.log(l)
	}
	return last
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

// writeStamp is the commit step's first write: the stamp record, when a
// run of p stamped, so it commits or rolls back with the rows that hold
// the stamp.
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
// is not 8 bytes answers a *CorruptError (CorruptRecord) until a stamped
// commit rewrites it. It answers ErrTxDone after the transaction ended.
// It reads only: it needs no Op.
func (r *ReadTx) StampHead() (head time.Time, ok bool, err error) {
	if !r.state.enter() {
		return time.Time{}, false, ErrTxDone
	}
	defer r.state.exit()
	last, err := guardRead(func() (lastStamp, error) {
		last, well := readStampRecord(r.tx.Bucket(libraryBucket))
		if !well {
			return last, &CorruptError{Namespace: libraryName, What: CorruptRecord}
		}
		return last, nil
	})
	if err != nil || !last.ok {
		return time.Time{}, false, err
	}
	return time.UnixMilli(last.ms).UTC(), true, nil
}
