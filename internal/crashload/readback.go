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
// whose row is stored and count's total.
type stored struct {
	rows  map[uint64]bool
	total int64
}

// marked is the marks' record of the operations: each one started, its
// answer ("ack", "unknown" or "failed"; absent while unanswered), and the
// last one started.
type marked struct {
	started map[uint64]bool
	answer  map[uint64]string
	last    uint64
}

func markedOf(marks []string) marked {
	m := marked{started: map[uint64]bool{}, answer: map[uint64]string{}}
	for _, line := range marks {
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

// checkRows is the read-back check of a read-only open, checks 4 and 5
// over the rows and the deletion schedule. Operation i is present when
// row i is stored. When its scheduled deleter is stored, row i is gone
// whether or not i ever committed, so i may be either: the rows alone
// cannot tell a deleted operation from a failed one.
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
// part and count's total against the marks and the seed, and answers
// what it read.
func readBack(img image) (stored, error) {
	s, t, err := declare()
	if err != nil {
		return stored{}, err
	}
	db, err := bolttable.OpenReadOnly(context.Background(), storePath(img.dir), s, bolttable.ReadOptions{})
	if err != nil {
		return stored{}, fmt.Errorf("the store does not open read-only: %w", err)
	}
	var got stored
	err = db.View(context.Background(), func(r *bolttable.ReadTx) (err error) {
		got, err = t.readRows(r, img.seed)
		if err == nil {
			err = t.leftovers(r, got)
		}
		return err
	})
	if cerr := closeReadDB(db); err == nil {
		err = cerr
	}
	if err == nil {
		err = answered(markedOf(img.marks), got)
	}
	return got, err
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

// answered applies check 4's answer rules to the rows present: every
// acknowledged operation present, no failed one, none present that never
// started, and at most the last step unanswered.
func answered(m marked, got stored) error {
	for _, i := range slices.Sorted(maps.Keys(got.rows)) {
		switch {
		case !m.started[i]:
			return fmt.Errorf("operation %d is present with no start mark", i)
		case m.answer[i] == markFailed:
			return fmt.Errorf("operation %d answered failed but is present", i)
		}
	}
	first, _ := groupOf(m.last)
	for _, i := range slices.Sorted(maps.Keys(m.started)) {
		switch {
		case m.answer[i] == markAcked && !got.rows[i] && !deletedBy(got, i):
			return fmt.Errorf("operation %d was acknowledged but is absent", i)
		case m.answer[i] == "" && i < first:
			return fmt.Errorf("operation %d is unanswered and not in the last step", i)
		}
	}
	return nil
}

// deletedBy reports whether operation i's scheduled deleter is stored.
// A deleter's own row is never deleted, since no operation five above a
// multiple of seven is one.
func deletedBy(got stored, i uint64) bool {
	d := i + 5
	return deletes(d, !grouped(d)) == i && got.rows[d]
}
