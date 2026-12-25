package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// The stamp phase: every operation of the workload binds an Op and
// stamps, so the stamp record moves with the commits; this phase reopens
// the store and runs its operations under a clock an hour back, so each
// stamp comes from the record the open read.
func init() { register("stamp", runStamps, checkFunc(checkStamp)) }

// stampOps is the stamp phase's operation count.
const stampOps = 30

func runStamps(w *workload) error {
	s, err := w.open()
	if err != nil {
		return err
	}
	w.clockBack = time.Hour
	defer func() { w.clockBack = 0 }()
	for range stampOps {
		if err = mustAck(w.update(s, payloadSize(w.ops+1))); err != nil {
			break
		}
	}
	return closing(s, err)
}

// stampFirst binds the operation's Op and stamps, as every operation of
// the workload does before its writes, and answers the stamp.
func stampFirst(tx *bolttable.Tx, back time.Duration) (time.Time, error) {
	if err := tx.SetOp(bolttable.Op{Now: time.Now().Add(-back)}); err != nil {
		return time.Time{}, err
	}
	return tx.Stamp()
}

// checkStamp is the stamp oracle: the record of an image's store reads as
// a well-formed stamp, present once any operation was acknowledged, and
// at or above the stamp every log row holds, since each operation stamped
// and its record committed with its log row.
func checkStamp(img image) error {
	if _, err := os.Lstat(storePath(img.dir)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	st, err := storedStamps(img.dir)
	if err != nil {
		return err
	}
	switch {
	case !st.ok && slices.ContainsFunc(img.marks, func(m string) bool { return strings.HasPrefix(m, "ack-") }):
		return errors.New("acknowledged operations left no stamp record")
	case st.logged && !st.ok:
		return fmt.Errorf("log row %d holds the stamp %v, and the store has no stamp record", st.topKey, st.top)
	case st.logged && st.top.After(st.head):
		return fmt.Errorf("log row %d holds the stamp %v, above the stamp record %v", st.topKey, st.top, st.head)
	}
	return nil
}

// stampState is what the stamp oracle reads of a store: its stamp head, and
// the highest stamp a log row holds with that row's key.
type stampState struct {
	head, top time.Time
	topKey    uint64
	ok        bool // a stamp record is present
	logged    bool // a log row is present
}

// storedStamps reads the stamps of the store in dir, opened read-only; a
// log row that is not logRowSize bytes fails the read.
func storedStamps(dir string) (stampState, error) {
	s, t, err := declareStored(storePath(dir))
	if err != nil {
		return stampState{}, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), storePath(dir), s, bolttable.ReadOptions{})
	if err != nil {
		return stampState{}, fmt.Errorf("the store does not open read-only: %w", err)
	}
	var st stampState
	err = db.View(context.Background(), func(r *bolttable.ReadTx) error {
		var headErr error
		if st.head, st.ok, headErr = r.StampHead(); headErr != nil {
			return fmt.Errorf("the stamp head: %w", headErr)
		}
		return t.log.Scan(r, bolttable.Range{}, func(k uint64, v *[]byte) (bool, error) {
			if len(*v) != logRowSize {
				return false, fmt.Errorf("log row %d holds %d bytes, want %d", k, len(*v), logRowSize)
			}
			at := time.UnixMilli(int64(binary.BigEndian.Uint64((*v)[8:16]))).UTC() //nolint:gosec // a stamp the workload wrote from an int64
			if !st.logged || at.After(st.top) {
				st.top, st.topKey = at, k
			}
			st.logged = true
			return true, nil
		})
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	return st, err
}
