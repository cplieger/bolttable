package bolttable

import (
	"bytes"
	"encoding/binary"
)

// Keep this name stable because manifest readers require a core section.
const coreSection = "core"

// Give incompatible extension bodies new section names so readers can
// preserve them as unknown. Keep the framing checked by splitEntries.
// A scope is a table ID, or the empty string for the namespace.
type section struct {
	name string
	body []byte // a count, then each entry's scope and body, by scope
}

type scopedEntry struct {
	scope string
	body  []byte
}

// Supply entries in strictly increasing scope order so splitEntries
// accepts the encoded section.
func appendEntries(b []byte, entries []scopedEntry) []byte {
	b = appendCount(b, len(entries))
	for _, e := range entries {
		b = appendString(b, e.scope)
		b = appendBytes(b, e.body)
	}
	return b
}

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

// A failed read leaves bad set so end rejects the record even when
// zero-valued fields would otherwise look valid.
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

// Bound counts and lengths by the remaining bytes so corrupt data
// cannot supply an unchecked allocation size.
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

func (r *byteReader) end() bool { return !r.bad && len(r.b) == 0 }

func appendCount(b []byte, n int) []byte { return binary.AppendUvarint(b, uint64(n)) } //nolint:gosec // G115: a length or count is never negative
