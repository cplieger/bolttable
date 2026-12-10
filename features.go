package bolttable

import (
	"bytes"
	"encoding/binary"
)

// coreSection is the feature section of the namespace kind, tables,
// codecs and descriptors. A section this build does not know is kept as
// stored: a package that changes a section's entry layout takes a new
// section name, so an older build never reads an entry it cannot split.
const coreSection = "core"

// section is one feature section: its scoped entries' framing as stored,
// each entry a scope (a table ID, or "" for the namespace) and a body.
type section struct {
	name string
	body []byte // a count, then each entry's scope and body, by scope
}

// scopedEntry is one entry of a section.
type scopedEntry struct {
	scope string
	body  []byte
}

// appendEntries frames entries, which are in scope order.
func appendEntries(b []byte, entries []scopedEntry) []byte {
	b = appendCount(b, len(entries))
	for _, e := range entries {
		b = appendString(b, e.scope)
		b = appendBytes(b, e.body)
	}
	return b
}

// splitEntries reads a section body, refusing a scope out of order or
// repeated and bytes after the last entry.
func splitEntries(body []byte) ([]scopedEntry, bool) {
	r := byteReader{b: body}
	n := r.count()
	entries := make([]scopedEntry, 0, n)
	for i := range n {
		e := scopedEntry{scope: r.str(), body: r.bytes()}
		if i > 0 && e.scope <= entries[i-1].scope {
			return nil, false
		}
		entries = append(entries, e)
	}
	return entries, r.end()
}

func appendBytes(b, v []byte) []byte { return append(appendCount(b, len(v)), v...) }

// byteReader reads the stored encoding: minimal unsigned varints and
// length-delimited strings. The first fault sets bad and every later
// read answers zero.
type byteReader struct {
	b   []byte
	bad bool
}

func (r *byteReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b)
	if r.bad || n <= 0 || len(binary.AppendUvarint(nil, v)) != n {
		r.bad = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

// count reads a count or length no larger than the bytes left, so a
// damaged value never sizes an allocation.
func (r *byteReader) count() int {
	v := r.uvarint()
	if v > uint64(len(r.b)) {
		r.bad = true
		return 0
	}
	return int(v) //nolint:gosec // G115: v is at most len(r.b)
}

func (r *byteReader) bytes() []byte {
	n := r.count()
	if r.bad {
		return nil
	}
	v := bytes.Clone(r.b[:n])
	r.b = r.b[n:]
	return v
}

func (r *byteReader) str() string { return string(r.bytes()) }

func (r *byteReader) byte1() byte {
	if r.bad || len(r.b) == 0 {
		r.bad = true
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

// flag reads a one-byte bit, 0 or 1.
func (r *byteReader) flag() bool {
	v := r.byte1()
	if v > 1 {
		r.bad = true
	}
	return v == 1
}

func (r *byteReader) uint64BE() uint64 {
	if r.bad || len(r.b) < 8 {
		r.bad = true
		return 0
	}
	v := binary.BigEndian.Uint64(r.b)
	r.b = r.b[8:]
	return v
}

// end reports whether every read succeeded and no byte is left.
func (r *byteReader) end() bool { return !r.bad && len(r.b) == 0 }

func appendCount(b []byte, n int) []byte { return binary.AppendUvarint(b, uint64(n)) } //nolint:gosec // G115: a length or count is never negative
