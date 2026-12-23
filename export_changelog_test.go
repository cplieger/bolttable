package bolttable

import (
	"encoding/binary"
	"slices"
)

func LogRevisions(r *ReadTx) (head, lastMark uint64, revs []uint64, err error) {
	h, err := readHead(r.tx)
	if err != nil {
		return 0, 0, nil, err
	}
	if lb := r.tx.Bucket(libraryBucket).Bucket([]byte("log")); lb != nil {
		_ = lb.ForEach(func(k, _ []byte) error {
			revs = append(revs, binary.BigEndian.Uint64(k))
			return nil
		})
	}
	return h.rev, h.lastMark, revs, nil
}

// HeadRecord answers r's stored head record, copied.
func HeadRecord(r *ReadTx) ([]byte, error) {
	return slices.Clone(r.tx.Bucket(libraryBucket).Get([]byte("head"))), nil
}

// LogEntry answers the stored log entry at rev, copied; nil when absent.
func LogEntry(r *ReadTx, rev uint64) []byte {
	lb := r.tx.Bucket(libraryBucket).Bucket([]byte("log"))
	if lb == nil {
		return nil
	}
	return slices.Clone(lb.Get(binary.BigEndian.AppendUint64(nil, rev)))
}

// SetHead counts the mutation so the test transaction commits the
// head record it plants.
func SetHead(tx *Tx, rev, lastMark uint64) error {
	tx.phys.writes++
	return tx.read.tx.Bucket(libraryBucket).Put(headKeyName, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, rev), lastMark))
}

func PendingRemoved(tx *Tx) int { return len(tx.run.removed) }
