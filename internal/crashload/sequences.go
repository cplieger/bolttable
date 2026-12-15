package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// The sequences phase: every operation of the workload keys its log row
// by log's NextID, and rows' explicit keys raise rows' sequence; this
// phase reopens the store and runs its operations, so both sequences go
// on from what the reopen read.
func init() { register("sequences", runSequences, checkFunc(checkSequences)) }

// sequenceOps is the sequences phase's operation count.
const sequenceOps = 30

func runSequences(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	for range sequenceOps {
		if err = mustAck(w.update(s, payloadSize(w.ops+1))); err != nil {
			break
		}
	}
	return closing(s, err)
}

// logRow is operation i's log row: i, its transaction's stamp in Unix
// milliseconds, then the open number it ran on, eight bytes each.
func logRow(i uint64, stamp time.Time, open int) []byte {
	b := binary.BigEndian.AppendUint64(nil, i)
	b = binary.BigEndian.AppendUint64(b, uint64(stamp.UnixMilli()))
	return binary.BigEndian.AppendUint64(b, uint64(open)) //nolint:gosec // an open number counts from 1
}

// logRowSize is a log row's length.
const logRowSize = 24

// putLog inserts entry into log under the key log's NextID draws.
func putLog(tx *bolttable.Tx, t *tables, entry *[]byte) error {
	id, err := t.log.NextID(tx)
	if err != nil {
		return err
	}
	return t.log.Put(tx, id, entry)
}

// checkSequences is the sequences oracle over a read-only open: rows'
// sequence is at or above every acknowledged operation's key, and log's
// at or above the count of acknowledged operations, since each drew a
// distinct log ID from 1. NextID answers the sequence plus one, or
// ErrSequenceExhausted at the top, so the next allocation is above them.
func checkSequences(img image) error {
	if _, err := os.Lstat(storePath(img.dir)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	var top, acks uint64
	for _, m := range img.marks {
		var i uint64
		if _, err := fmt.Sscanf(m, "ack-%d", &i); err == nil {
			top, acks = max(top, i), acks+1
		}
	}
	rows, log, err := storedSequences(img.dir)
	switch {
	case err != nil:
		return err
	case rows < top:
		return fmt.Errorf("table rows' sequence %d is below the acknowledged key %d", rows, top)
	case log < acks:
		return fmt.Errorf("table log's sequence %d is below the %d acknowledged operations' IDs", log, acks)
	}
	return nil
}

// storedSequences answers the sequences of rows and log in the store in
// dir, opened read-only.
func storedSequences(dir string) (rows, log uint64, err error) {
	s, t, err := declareStored(storePath(dir))
	if err != nil {
		return 0, 0, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), storePath(dir), s, bolttable.ReadOptions{})
	if err != nil {
		return 0, 0, fmt.Errorf("the store does not open read-only: %w", err)
	}
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		if rows, err = t.rows.Sequence(r); err != nil {
			return err
		}
		log, err = t.log.Sequence(r)
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, 0, fmt.Errorf("the sequences: %w", err)
	}
	return rows, log, nil
}
