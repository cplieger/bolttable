package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/cplieger/bolttable/v2"
)

// stored is what the read-back reads of an image's store: the operations
// whose row is stored, the operations a log row holds with that row, and
// count's total.
type stored struct {
	rows    map[uint64]bool
	present map[uint64]logged
	total   int64
}

// logged is a present operation's log row: its key and its stamp in Unix
// milliseconds.
type logged struct {
	key, stamp uint64
}

// marked is the marks' record of the operations: each one started, its
// answer ("ack", "unknown" or "failed"; absent while unanswered), each
// attempt mark's operations in join order, and the last one started.
type marked struct {
	started   map[uint64]bool
	answer    map[uint64]string
	attempted map[uint64]bool
	attempts  [][]uint64
	last      uint64
}

func markedOf(marks []string) marked {
	m := marked{started: map[uint64]bool{}, answer: map[uint64]string{}, attempted: map[uint64]bool{}}
	for _, line := range marks {
		if rest, ok := strings.CutPrefix(line, "attempt "); ok {
			m.attempts = append(m.attempts, attemptOps(rest))
			for _, i := range m.attempts[len(m.attempts)-1] {
				m.attempted[i] = true
			}
			continue
		}
		kind, num, ok := strings.Cut(line, "-")
		i, err := strconv.ParseUint(num, 10, 64)
		if !ok || err != nil {
			continue
		}
		switch kind {
		case "start":
			m.started[i] = true
			m.last = max(m.last, i)
		case markAcked, markUnknown, markFailed:
			m.answer[i] = kind
		}
	}
	return m
}

// attemptOps reads the operations an attempt mark's labels name, after
// its ordinal; a library attempt names none.
func attemptOps(rest string) []uint64 {
	var ops []uint64
	for _, label := range strings.Fields(rest)[1:] {
		if i, err := strconv.ParseUint(strings.TrimPrefix(label, "op-"), 10, 64); err == nil && strings.HasPrefix(label, "op-") {
			ops = append(ops, i)
		}
	}
	return ops
}

// checkRows is the read-back check of a read-only open, checks 4 and 5:
// an operation is present when a log row holds its number, the marks'
// answer and attempt rules hold over the present set, and every present
// operation is whole and every absent one wholly absent.
func checkRows(img image) error {
	if _, err := os.Lstat(storePath(img.dir)); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	_, err := readBack(img)
	return err
}

// readBack opens the image's store read-only, checks every row, entry,
// part, blob and count's total against the marks and the seed, and answers
// what it read.
func readBack(img image) (stored, error) {
	s, t, err := declareStored(storePath(img.dir))
	if err != nil {
		return stored{}, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), storePath(img.dir), s, bolttable.ReadOptions{})
	if err != nil {
		return stored{}, fmt.Errorf("the store does not open read-only: %w", err)
	}
	var got stored
	var blobErr error
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		got, err = t.readRows(r, img.seed)
		if err == nil {
			got.present, err = t.readLog(r)
		}
		if err == nil {
			err = t.leftovers(r, got)
		}
		if err == nil {
			blobErr = t.wholeBlobs(r, got, img.seed)
		}
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	if err == nil {
		err = answered(markedOf(img.marks), got)
	}
	if err == nil {
		err = got.whole()
	}
	if err == nil {
		err = blobErr // judged after the rows, so a row's own failure names the row
	}
	return got, err
}

// readLog reads every log row as the operation it holds; a row of
// another length or a second row of one operation fails the read.
func (t *tables) readLog(r *bolttable.ReadTx) (map[uint64]logged, error) {
	present := map[uint64]logged{}
	err := t.log.Scan(r, bolttable.Range{}, func(k uint64, v *[]byte) (bool, error) {
		if len(*v) != logRowSize {
			return false, fmt.Errorf("log row %d holds %d bytes, want %d", k, len(*v), logRowSize)
		}
		i := binary.BigEndian.Uint64(*v)
		if prev, dup := present[i]; dup {
			return false, fmt.Errorf("log rows %d and %d both hold operation %d", prev.key, k, i)
		}
		present[i] = logged{key: k, stamp: binary.BigEndian.Uint64((*v)[8:16])}
		return true, nil
	})
	return present, err
}

// readRows reads every stored row and checks that it is whole: its exact
// payload, its by_tag entry and its two parts.
func (t *tables) readRows(r *bolttable.ReadTx, seed int64) (stored, error) {
	got := stored{rows: map[uint64]bool{}}
	err := t.rows.Scan(r, bolttable.Range{}, func(i uint64, p *[]byte) (bool, error) {
		got.rows[i] = true
		if (len(*p) != payloadSize(i) && len(*p) != failSize) || !bytes.Equal(*p, payload(seed, i, len(*p))) {
			return false, fmt.Errorf("row %d holds another payload", i)
		}
		return true, t.wholeRow(r, i, *p)
	})
	if err != nil {
		return stored{}, err
	}
	if got.total, err = t.count.Total(r); err != nil {
		return stored{}, fmt.Errorf("count's total: %w", err)
	}
	if n := int64(len(got.rows)); got.total != n {
		return stored{}, fmt.Errorf("count's total is %d, want the %d rows present", got.total, n)
	}
	return got, nil
}

// wholeRow checks row i's by_tag entry, through Lookup and Row, and its
// two parts.
func (t *tables) wholeRow(r *bolttable.ReadTx, i uint64, p []byte) error {
	hit, found, err := t.byTag.Lookup(r, rowKey(i))
	if err == nil && (!found || hit.RowKey != i) {
		err = errors.New("no entry names it")
	}
	if err == nil {
		if _, found, err = t.byTag.Row(r, hit); err == nil && !found {
			err = errors.New("the index's Row does not confirm it")
		}
	}
	if err != nil {
		return fmt.Errorf("row %d's by_tag entry: %w", i, err)
	}
	for _, k := range partKeys(i) {
		part, found, err := t.parts.Get(r, k)
		switch {
		case err != nil:
			return fmt.Errorf("part %x of row %d: %w", k, i, err)
		case !found:
			return fmt.Errorf("row %d lacks its part %x", i, k)
		case !bytes.Equal(part, p[:tagSize]):
			return fmt.Errorf("part %x of row %d holds another value", k, i)
		}
	}
	return nil
}

// leftovers checks that no part and no by_tag entry outlives its row.
func (t *tables) leftovers(r *bolttable.ReadTx, got stored) error {
	err := t.parts.Scan(r, bolttable.Range{}, func(k []byte, _ *[]byte) (bool, error) {
		if len(k) < 8 || !got.rows[binary.BigEndian.Uint64(k)] || !slices.ContainsFunc(partKeys(binary.BigEndian.Uint64(k)), func(p []byte) bool { return bytes.Equal(p, k) }) {
			return false, fmt.Errorf("part %x names no row present", k)
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	return t.byTag.Scan(r, bolttable.Range{}, func(hit bolttable.IndexHit[uint64]) (bool, error) {
		if !got.rows[hit.RowKey] || !bytes.Equal(hit.IndexKey, rowKey(hit.RowKey)) {
			return false, fmt.Errorf("a by_tag entry of operation %d names no row present", hit.RowKey)
		}
		return true, nil
	})
}

// wholeBlobs checks every blob: blob i is stored exactly when row i is,
// holding the payload of the latest present operation that wrote it,
// operation i or its overwrite at i + 3.
func (t *tables) wholeBlobs(r *bolttable.ReadTx, got stored, seed int64) error {
	w := &workload{seed: seed}
	n := 0
	err := t.blobs.Scan(r, bolttable.Range{}, func(i uint64, b *bolttable.Blob) (bool, error) {
		n++
		if !got.rows[i] {
			return false, fmt.Errorf("blob %d names no row present", i)
		}
		writer := i
		if o := i + 3; overwrites(o, !grouped(o)) == i {
			if _, present := got.present[o]; present {
				writer = o
			}
		}
		if want := w.blob(i, writer); !b.Base.Equal(want.Base) || !bytes.Equal(b.Data, want.Data) {
			return false, fmt.Errorf("blob %d holds another payload than operation %d's", i, writer)
		}
		return true, nil
	})
	if err == nil && n != len(got.rows) {
		err = fmt.Errorf("%d blobs are stored for the %d rows present", n, len(got.rows))
	}
	return err
}

// answered applies check 4's rules to the present operations: every
// acknowledged one present and no failed one, none present that never
// started or that no attempt mark names, at most the last step
// unanswered, each attempt's operations all present or all absent, and,
// in attempt order and join order, log keys rising and stamps never
// falling.
func answered(m marked, got stored) error {
	for _, i := range slices.Sorted(maps.Keys(got.present)) {
		switch {
		case !m.started[i]:
			return fmt.Errorf("operation %d is present with no start mark", i)
		case m.answer[i] == markFailed:
			return fmt.Errorf("operation %d answered failed but is present", i)
		case !m.attempted[i]:
			return fmt.Errorf("operation %d is present and no attempt mark names it", i)
		}
	}
	first, _ := groupOf(m.last)
	for _, i := range slices.Sorted(maps.Keys(m.started)) {
		_, present := got.present[i]
		switch {
		case m.answer[i] == markAcked && !present:
			return fmt.Errorf("operation %d was acknowledged but is absent", i)
		case m.answer[i] == "" && i < first:
			return fmt.Errorf("operation %d is unanswered and not in the last step", i)
		}
	}
	return commitOrder(m.attempts, got.present)
}

// commitOrder checks each attempt is all present or all absent, and that
// the present operations' log keys rise and stamps never fall in commit
// order.
func commitOrder(attempts [][]uint64, present map[uint64]logged) error {
	var prev logged
	var prevOp uint64
	for _, ops := range attempts {
		if n := presentOf(ops, present); n != 0 && n != len(ops) {
			return fmt.Errorf("the attempt of operations %v is %d of %d present", ops, n, len(ops))
		}
		for _, i := range ops {
			l, ok := present[i]
			switch {
			case !ok:
				continue
			case prevOp != 0 && l.key <= prev.key:
				return fmt.Errorf("operation %d's log key %d is not above operation %d's %d, committed before it", i, l.key, prevOp, prev.key)
			case prevOp != 0 && l.stamp < prev.stamp:
				return fmt.Errorf("operation %d's stamp %d falls below operation %d's %d, committed before it", i, l.stamp, prevOp, prev.stamp)
			}
			prev, prevOp = l, i
		}
	}
	return nil
}

// presentOf counts the present operations of ops.
func presentOf(ops []uint64, present map[uint64]logged) int {
	n := 0
	for _, i := range ops {
		if _, ok := present[i]; ok {
			n++
		}
	}
	return n
}

// whole is check 5 over the present set: a present operation's row is
// stored unless its scheduled deleter is present, when it is gone, and an
// absent operation's row is never stored. That a stored row is whole and
// leaves nothing behind is readRows' and leftovers'.
func (got stored) whole() error {
	for _, i := range slices.Sorted(maps.Keys(got.rows)) {
		if _, ok := got.present[i]; !ok {
			return fmt.Errorf("operation %d is absent but its row is stored", i)
		}
	}
	for _, i := range slices.Sorted(maps.Keys(got.present)) {
		switch d, gone := got.deletedBy(i); {
		case gone && got.rows[i]:
			return fmt.Errorf("operation %d's row outlives its deletion by operation %d", i, d)
		case !gone && !got.rows[i]:
			return fmt.Errorf("operation %d is present but its row is absent", i)
		}
	}
	return nil
}

// deletedBy answers operation i's scheduled deleter and whether it is
// present: the operation five above it, or the fenced operation for the
// row it deletes.
func (got stored) deletedBy(i uint64) (uint64, bool) {
	d := i + 5
	if i == fencedDeletes {
		d = fencedOp
	}
	_, present := got.present[d]
	return d, deletes(d, !grouped(d)) == i && present
}
