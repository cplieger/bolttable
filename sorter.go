package bolttable

import (
	"bufio"
	"bytes"
	"cmp"
	"container/heap"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"slices"
)

// sortBytes is how much a sorter holds in memory before it writes a sorted
// run to its file. Tests lower it.
var sortBytes = 16 << 20

// sorter puts any number of entries in key order in little memory: it sorts
// sortBytes of them at a time, keeps each sorted run in a file without a
// name, and merges the runs at the end.
type sorter struct {
	create  func() (*os.File, error) // makes the file for the runs
	f       *os.File
	entries []entry
	runs    []*sortedRun
	size    int
	at      int64
}

type sortedRun struct {
	r          *bufio.Reader
	next       entry
	from, size int64
}

func (s *sorter) add(key, value []byte) error {
	s.entries = append(s.entries, entry{key: key, value: value})
	if s.size += len(key) + len(value) + 64; s.size < sortBytes {
		return nil
	}
	return s.spill()
}

func (s *sorter) sort() {
	slices.SortFunc(s.entries, compareEntries)
}

// compareEntries orders entries by key and those of one key by value, so the
// order never depends on where a run ended.
func compareEntries(a, b entry) int {
	return cmp.Or(bytes.Compare(a.key, b.key), bytes.Compare(a.value, b.value))
}

func (s *sorter) spill() error {
	if s.f == nil {
		f, err := s.create()
		if err != nil {
			return err
		}
		s.f = f
	}
	s.sort()
	w := bufio.NewWriterSize(s.f, 1<<18)
	from := s.at
	var n [binary.MaxVarintLen64]byte
	for _, e := range s.entries {
		for _, part := range [][]byte{e.key, e.value} {
			l := binary.PutUvarint(n[:], uint64(len(part)))
			_, _ = w.Write(n[:l]) // Flush answers the first error
			_, _ = w.Write(part)
			s.at += int64(l + len(part))
		}
	}
	s.runs = append(s.runs, &sortedRun{from: from, size: s.at - from})
	clear(s.entries)
	s.entries, s.size = s.entries[:0], 0
	return w.Flush()
}

// merge hands every entry to do, in key order.
func (s *sorter) merge(do func(key, value []byte) error) error { //nolint:gocognit // one pass whose steps stand in the order they happen
	if s.f == nil {
		s.sort()
		for _, e := range s.entries {
			if err := do(e.key, e.value); err != nil {
				return err
			}
		}
		return nil
	}
	if err := s.spill(); err != nil {
		return err
	}
	var h runHeap
	for _, r := range s.runs {
		r.r = bufio.NewReaderSize(io.NewSectionReader(s.f, r.from, r.size), 1<<16)
		ok, err := r.read()
		if err != nil {
			return err
		}
		if ok {
			h = append(h, r)
		}
	}
	heap.Init(&h)
	for len(h) > 0 {
		if err := do(h[0].next.key, h[0].next.value); err != nil {
			return err
		}
		ok, err := h[0].read()
		if err != nil {
			return err
		}
		if ok {
			heap.Fix(&h, 0)
		} else {
			heap.Pop(&h)
		}
	}
	return nil
}

func (s *sorter) close() {
	if s.f != nil {
		_ = s.f.Close()
	}
	s.f, s.entries, s.runs = nil, nil, nil
}

func (r *sortedRun) read() (bool, error) {
	var parts [2][]byte
	for i := range parts {
		n, err := binary.ReadUvarint(r.r)
		if i == 0 && errors.Is(err, io.EOF) {
			return false, nil
		}
		if err == nil {
			parts[i] = make([]byte, n)
			_, err = io.ReadFull(r.r, parts[i])
		}
		if err != nil {
			return false, err
		}
	}
	r.next = entry{key: parts[0], value: parts[1]}
	return true, nil
}

type runHeap []*sortedRun

func (h runHeap) Len() int           { return len(h) }
func (h runHeap) Less(i, j int) bool { return compareEntries(h[i].next, h[j].next) < 0 }
func (h runHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *runHeap) Push(x any)        { r, _ := x.(*sortedRun); *h = append(*h, r) }
func (h *runHeap) Pop() any {
	old := *h
	r := old[len(old)-1]
	*h = old[:len(old)-1]
	return r
}
