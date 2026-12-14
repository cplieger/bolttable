package ordkey_test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2/ordkey"
)

// script turns fuzz bytes into components: a selector byte (the kind's
// index, bit 7 for descending), then the value: a length byte and that many
// bytes, 8 big-endian bytes, or a time's 8-byte seconds since year one and
// 4-byte nanoseconds. A script that ends early reads as zeros.
type script []byte

func (s *script) next() byte {
	if len(*s) == 0 {
		return 0
	}
	c := (*s)[0]
	*s = (*s)[1:]
	return c
}

func (s *script) take(n int) []byte {
	b := make([]byte, n)
	*s = (*s)[copy(b, *s):]
	return b
}

func (s *script) component() component {
	sel := s.next()
	return s.value(kind((sel&0x7f)%byte(kinds)), sel&0x80 != 0)
}

func (s *script) value(k kind, d bool) component {
	c := component{kind: k, desc: d}
	switch k {
	case kBytes, kString:
		c.b = s.take(int(s.next()))
	case kInt64:
		c.i = int64(binary.BigEndian.Uint64(s.take(8)))
	case kUint64:
		c.u = binary.BigEndian.Uint64(s.take(8))
	case kTime:
		sec := int64(binary.BigEndian.Uint64(s.take(8)))
		c.t = instant(sec, binary.BigEndian.Uint32(s.take(4))%1e9)
	}
	return c
}

// maxTuple bounds a scripted tuple's length.
const maxTuple = 8

// tuple reads components until the script ends, at most maxTuple.
func (s *script) tuple() []component {
	var t []component
	for len(*s) > 0 && len(t) < maxTuple {
		t = append(t, s.component())
	}
	return t
}

// sibling reads a tuple of a's layout and at most a's length, each
// component a's value, a fresh value or a neighbour of a's value.
func (s *script) sibling(a []component) []component {
	b := make([]component, int(s.next())%(len(a)+1))
	for i := range b {
		switch s.next() % 3 {
		case 0:
			b[i] = a[i]
		case 1:
			b[i] = s.value(a[i].kind, a[i].desc)
		default:
			b[i] = neighbour(a[i], s.next())
		}
	}
	return b
}

// neighbour is a value next to c's: bytes with the last byte removed (x
// even) or one of 00, 01 and FF added, an integer or a time x away.
func neighbour(c component, x byte) component {
	n := c
	switch c.kind {
	case kBytes, kString:
		if x&1 == 0 && len(c.b) > 0 {
			n.b = c.b[:len(c.b)-1]
		} else {
			n.b = append(slices.Clone(c.b), []byte{0x00, 0x01, 0xff}[x%3])
		}
	case kInt64:
		n.i = c.i + int64(int8(x))
	case kUint64:
		n.u = c.u + uint64(int64(int8(x)))
	case kTime:
		n.t = c.t.Add(time.Duration(int8(x)))
	}
	return n
}

// scriptOf is the script that reads as tuple.
func scriptOf(tuple ...component) []byte {
	var s []byte
	for _, c := range tuple {
		sel := byte(c.kind)
		if c.desc {
			sel |= 0x80
		}
		s = append(s, sel)
		switch c.kind {
		case kBytes, kString:
			s = append(append(s, byte(len(c.b))), c.b...)
		case kInt64:
			s = binary.BigEndian.AppendUint64(s, uint64(c.i))
		case kUint64:
			s = binary.BigEndian.AppendUint64(s, c.u)
		case kTime:
			s = binary.BigEndian.AppendUint64(s, uint64(seconds(c.t)))
			s = binary.BigEndian.AppendUint32(s, uint32(c.t.Nanosecond()))
		}
	}
	return s
}

func FuzzRoundTrip(f *testing.F) {
	for _, vs := range boundaries {
		for _, v := range vs {
			f.Add(scriptOf(both(v)...))
		}
	}
	f.Add(scriptOf(str("a"), i64(-1), desc(tim(time.Unix(0, 0))), byt("\x00\xff"), desc(u64(7))))
	f.Fuzz(func(t *testing.T, data []byte) {
		s := script(data)
		checkRoundTrip(t, s.tuple())
	})
}

func FuzzOrder(f *testing.F) {
	f.Add(scriptOf(str("a")), []byte{1, 2, 3})                    // ("a") against ("a\x00")
	f.Add(scriptOf(byt("a")), []byte{1, 2, 0})                    // ("a") against ("")
	f.Add(scriptOf(byt("a\x00")), []byte{1, 2, 0})                // ("a\x00") against ("a")
	f.Add(scriptOf(desc(str("a"))), []byte{1, 2, 5})              // descending ("a") against ("a\xff")
	f.Add(scriptOf(desc(byt("\x00\x01"))), []byte{1, 2, 0})       // descending ("\x00\x01") against ("\x00")
	f.Add(scriptOf(i64(0)), []byte{1, 2, 0xff})                   // 0 against -1
	f.Add(scriptOf(desc(i64(math.MinInt64))), []byte{1, 2, 0xff}) // MinInt64 against MaxInt64
	f.Add(scriptOf(u64(0)), []byte{1, 2, 0xff})                   // 0 against MaxUint64
	f.Add(scriptOf(tim(time.Unix(0, 0))), []byte{1, 2, 0xff})     // the epoch against a nanosecond before it
	f.Add(scriptOf(desc(tim(latest))), []byte{1, 2, 1})           // the latest instant against an earlier one
	f.Add(scriptOf(str("a"), i64(1)), []byte{1})                  // ("a", 1) against ("a")
	f.Add(scriptOf(str("a"), desc(tim(earliest)), u64(3)), []byte{3, 0, 2, 0, 1, 2, 4})
	// 17-byte values sharing 16 bytes, 00 against 01 at byte 17
	f.Add(scriptOf(byt(shared16+"\x00")), append([]byte{1, 1, 17}, shared16+"\x01"...))
	f.Add(scriptOf(desc(str(shared16+"\x00"))), append([]byte{1, 1, 17}, shared16+"\x01"...))
	f.Fuzz(func(t *testing.T, data, siblingScript []byte) {
		s, sib := script(data), script(siblingScript)
		a := s.tuple()
		b := sib.sibling(a)
		ea, eb := encode(a...), encode(b...)
		if got, want := cmp.Compare(bytes.Compare(ea, eb), 0), compareTuples(a, b); got != want {
			t.Errorf("% X against % X compares %d, but %v against %v is %d", ea, eb, got, a, b, want)
		}
		if got, want := cmp.Compare(bytes.Compare(eb, ea), 0), compareTuples(b, a); got != want {
			t.Errorf("% X against % X compares %d, but %v against %v is %d", eb, ea, got, b, a, want)
		}
	})
}

// readAll reads r with the calls of calls' tuple, then Done, and reports
// whether every read and Done succeeded. A failure must wrap the sentinel
// its call documents and leave the reader where it was.
func readAll(t *testing.T, r *ordkey.Reader, calls script) ([]component, bool) {
	t.Helper()
	var got []component
	for len(calls) > 0 && len(got) < maxTuple {
		call := calls.component()
		before := *r
		c, err := read(r, call)
		if err != nil {
			if !errors.Is(err, ordkey.ErrMalformed) {
				t.Errorf("a %s read failed with %v, which does not wrap ErrMalformed", call, err)
			}
			if !reflect.DeepEqual(before, *r) {
				t.Errorf("a failed %s read moved the reader", call)
			}
			return nil, false
		}
		got = append(got, c)
	}
	if err := r.Done(); err != nil {
		if !errors.Is(err, ordkey.ErrTrailing) {
			t.Errorf("Done: %v, which does not wrap ErrTrailing", err)
		}
		return nil, false
	}
	return got, true
}

func FuzzCanonical(f *testing.F) {
	for _, vs := range boundaries {
		for _, v := range vs {
			for _, c := range both(v) {
				f.Add(encode(c), scriptOf(c))
			}
		}
	}
	tuple := []component{str("a"), desc(byt("\x00\xff")), i64(-1), desc(tim(latest))}
	f.Add(encode(tuple...), scriptOf(tuple...))
	f.Add([]byte{0x10, 0x00, 0x02}, scriptOf(byt("")))
	f.Add([]byte{0x90, 0xff, 0x01, 0xff, 0xfe}, scriptOf(desc(byt(""))))
	f.Add([]byte{0x30, 0x80, 0, 0, 0, 0, 0, 0, 0, 0x3b, 0x9a, 0xca, 0x00}, scriptOf(tim(time.Time{})))
	f.Add([]byte{0x11, 0x61}, scriptOf(str("")))
	f.Add([]byte{0x21, 0, 0, 0, 0, 0, 0, 0, 0, 0}, scriptOf(u64(0)))
	f.Fuzz(func(t *testing.T, input, callScript []byte) {
		in := slices.Clone(input)
		got, ok := readAll(t, ordkey.NewReader(input), script(callScript))
		if !bytes.Equal(input, in) {
			t.Fatalf("reading changed % X into % X", in, input)
		}
		if enc := encode(got...); ok && !bytes.Equal(enc, input) {
			t.Errorf("% X read as %v, which appends as % X", input, got, enc)
		}
		calls := script(callScript)
		if own := calls.tuple(); !ok && bytes.Equal(encode(own...), input) {
			t.Errorf("% X, which %v appends as, was refused", input, own)
		}
	})
}

func FuzzPrefixEnd(f *testing.F) {
	f.Add([]byte(nil), []byte("a"), uint8(0))
	f.Add([]byte{0xff, 0xff}, []byte{0x00}, uint8(2))
	f.Add([]byte{0xff, 0xff}, []byte{}, uint8(1))
	f.Add([]byte{0x11, 0x61, 0x00, 0x01}, []byte{0x20}, uint8(4))
	f.Add([]byte{0x11, 0x61, 0x00, 0x01}, []byte{0x02}, uint8(3))
	f.Add([]byte{0x11, 0x61, 0xff}, []byte{0xff}, uint8(2))
	f.Add([]byte{0x01, 0xfe}, []byte{0xff, 0x00}, uint8(1))
	f.Fuzz(func(t *testing.T, p, tail []byte, keep uint8) {
		k := append(slices.Clone(p[:min(int(keep), len(p))]), tail...)
		in := slices.Clone(p)
		end := ordkey.PrefixEnd(p)
		inRange := bytes.Compare(p, k) <= 0 && (end == nil || bytes.Compare(k, end) < 0)
		if starts := bytes.HasPrefix(k, p); starts != inRange {
			t.Errorf("key % X: starts with % X is %v, but [p, % X) holding it is %v", k, p, starts, end, inRange)
		}
		for i := range end {
			end[i] ^= 0x55
		}
		if !bytes.Equal(p, in) {
			t.Errorf("PrefixEnd changed % X into % X, or answered a slice sharing it", in, p)
		}
	})
}
