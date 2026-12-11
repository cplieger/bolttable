package main

import (
	"context"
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
// the workload does before its writes.
func stampFirst(tx *bolttable.Tx, back time.Duration) error {
	if err := tx.SetOp(bolttable.Op{Now: time.Now().Add(-back)}); err != nil {
		return err
	}
	_, err := tx.Stamp()
	return err
}

// checkStamp is the stamp oracle: the record of an image's store reads as
// a well-formed stamp, and is present once any operation was
// acknowledged, since each one stamped and its record committed with it.
func checkStamp(img image) error {
	if _, err := os.Lstat(storePath(img.dir)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	_, ok, err := storedStampHead(img.dir)
	if err != nil {
		return err
	}
	if !ok && slices.ContainsFunc(img.marks, func(m string) bool { return strings.HasPrefix(m, "ack-") }) {
		return errors.New("acknowledged operations left no stamp record")
	}
	return nil
}

// storedStampHead answers the stamp head of the store in dir, opened
// read-only.
func storedStampHead(dir string) (time.Time, bool, error) {
	s, _, err := declare()
	if err != nil {
		return time.Time{}, false, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), storePath(dir), s, bolttable.ReadOptions{})
	if err != nil {
		return time.Time{}, false, fmt.Errorf("the store does not open read-only: %w", err)
	}
	var head time.Time
	var ok bool
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		head, ok, err = r.StampHead()
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("the stamp head: %w", err)
	}
	return head, ok, nil
}
