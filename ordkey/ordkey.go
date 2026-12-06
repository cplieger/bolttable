// Package ordkey encodes order-preserving, unambiguous tuple keys. Each
// Append call adds one self-delimiting component; a tuple's bytes sort as
// the tuple does, component by component, and a shorter tuple sorts before
// every longer tuple it is a prefix of. No length prefix precedes a
// variable field. No call mutates its input.
package ordkey

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
)

var (
	// ErrMalformed reports a component of another kind or direction than
	// the Read method asked for, or one whose bytes no Append call writes.
	ErrMalformed = errors.New("ordkey: malformed component")

	// ErrTrailing reports bytes left after the last component Done expected.
	ErrTrailing = errors.New("ordkey: trailing bytes")
)

// The kind bytes are the o1 layout: changing one changes every stored key.
const (
	kindBytes  byte = 0x10
	kindString byte = 0x11
	kindInt64  byte = 0x20
	kindUint64 byte = 0x21
	kindTime   byte = 0x30

	// desc marks a descending kind; its payload is the ascending one's
	// bitwise complement.
	desc byte = 0x80
)

var kindNames = map[byte]string{
	kindBytes: "bytes", kindString: "string", kindInt64: "int64", kindUint64: "uint64", kindTime: "time",
}

const signBit = 1 << 63

// yearOne is the seconds from 0001-01-01 UTC, where time.Time counts its
// whole seconds from, to the Unix epoch. Adding and subtracting it wraps, so
// every Time's stored seconds survive (time.Unix and Time.Unix wrap alike).
const yearOne = 62135596800

// flipSign maps int64 order onto uint64 order.
func flipSign(v int64) uint64 { return uint64(v) ^ signBit } //nolint:gosec // G115: the bits are kept, only the sign bit flips

func unflipSign(u uint64) int64 { return int64(u ^ signBit) } //nolint:gosec // G115: the inverse of flipSign

// mask is the byte a payload of kind k is XORed with.
func mask(k byte) byte {
	if k&desc != 0 {
		return 0xff
	}
	return 0
}

// head starts a component of kind k whose payload is at least n bytes.
// It clips dst first, so no append writes into spare capacity that another
// key built on the same prefix, or the value being appended, may hold.
func head(dst []byte, k byte, n int) []byte {
	return append(slices.Grow(slices.Clip(dst), 1+n), k)
}

func appendEscaped[T string | []byte](dst []byte, k byte, v T) []byte {
	m := mask(k)
	dst = head(dst, k, len(v)+2)
	for i := range len(v) {
		if v[i] == 0 {
			dst = append(dst, m, 0xff^m)
		} else {
			dst = append(dst, v[i]^m)
		}
	}
	return append(dst, m, 0x01^m)
}

func appendUint(dst []byte, k byte, v uint64) []byte {
	if k&desc != 0 {
		v = ^v
	}
	return binary.BigEndian.AppendUint64(head(dst, k, 8), v)
}

func appendTime(dst []byte, k byte, t time.Time) []byte {
	s, ns := t.Unix()+yearOne, t.Nanosecond()
	// Time.UnmarshalBinary does not range-check nanoseconds (up to 2^30-1):
	// carry the extra second, saturating at the last instant, so no key is
	// written that the reader refuses.
	if ns >= 1e9 {
		if s == math.MaxInt64 {
			ns = 1e9 - 1
		} else {
			s, ns = s+1, ns-1e9
		}
	}
	sec, n := flipSign(s), uint32(ns)
	if k&desc != 0 {
		sec, n = ^sec, ^n
	}
	dst = binary.BigEndian.AppendUint64(head(dst, k, 12), sec)
	return binary.BigEndian.AppendUint32(dst, n)
}

// AppendBytes appends b as one component. Embedded zero bytes keep order.
func AppendBytes(dst, b []byte) []byte { return appendEscaped(dst, kindBytes, b) }

// AppendString appends s as one component, byte for byte; s need not be
// valid UTF-8.
func AppendString(dst []byte, s string) []byte { return appendEscaped(dst, kindString, s) }

// AppendInt64 appends v so that negative values sort before positive ones.
func AppendInt64(dst []byte, v int64) []byte { return appendUint(dst, kindInt64, flipSign(v)) }

// AppendUint64 appends v in numeric order.
func AppendUint64(dst []byte, v uint64) []byte { return appendUint(dst, kindUint64, v) }

// AppendTime appends t's instant over the full time.Time range. Its
// location and monotonic reading are not kept: two Times for one instant
// encode alike.
func AppendTime(dst []byte, t time.Time) []byte { return appendTime(dst, kindTime, t) }

// AppendBytesDesc appends b as one component that sorts in reverse byte
// order. Only ReadBytesDesc reads it.
func AppendBytesDesc(dst, b []byte) []byte { return appendEscaped(dst, kindBytes|desc, b) }

// AppendStringDesc appends s as one component that sorts in reverse byte
// order. Only ReadStringDesc reads it.
func AppendStringDesc(dst []byte, s string) []byte { return appendEscaped(dst, kindString|desc, s) }

// AppendInt64Desc appends v so that larger values sort first. Only
// ReadInt64Desc reads it.
func AppendInt64Desc(dst []byte, v int64) []byte { return appendUint(dst, kindInt64|desc, flipSign(v)) }

// AppendUint64Desc appends v so that larger values sort first. Only
// ReadUint64Desc reads it.
func AppendUint64Desc(dst []byte, v uint64) []byte { return appendUint(dst, kindUint64|desc, v) }

// AppendTimeDesc appends t's instant so that later instants sort first,
// over the full time.Time range, keeping neither location nor monotonic
// reading. Only ReadTimeDesc reads it.
func AppendTimeDesc(dst []byte, t time.Time) []byte { return appendTime(dst, kindTime|desc, t) }

// PrefixEnd returns the smallest key above every key that starts with
// prefix, for a [prefix, PrefixEnd(prefix)) range. It returns nil when no
// such key exists (prefix is empty or all 0xff), meaning the range has no
// upper bound. It never modifies prefix.
func PrefixEnd(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			end := slices.Clone(prefix[:i+1])
			end[i]++
			return end
		}
	}
	return nil
}

// Reader decodes components in the order they were appended. Each Read
// method refuses a component of another kind or direction, or a malformed
// one, with an error wrapping ErrMalformed, and then consumes nothing.
// A Reader never modifies the bytes it reads.
type Reader struct {
	b   []byte
	off int
	n   int // the next component's index, which errors name
}

// NewReader returns a Reader over b. It does not copy b; the caller keeps b
// unchanged while the Reader is in use.
func NewReader(b []byte) *Reader { return &Reader{b: b} }

func (r *Reader) malformed(k byte) error {
	want := kindNames[k&^desc]
	if k&desc != 0 {
		want = "descending " + want
	}
	return fmt.Errorf("%w: component %d is not a well-formed %s", ErrMalformed, r.n, want)
}

// payload returns the bytes after the next component's kind byte, and
// false when that byte is not k.
func (r *Reader) payload(k byte) ([]byte, bool) {
	if r.off >= len(r.b) || r.b[r.off] != k {
		return nil, false
	}
	return r.b[r.off+1:], true
}

// consume moves past the next component, whose payload is n bytes.
func (r *Reader) consume(n int) {
	r.off += 1 + n
	r.n++
}

func (r *Reader) escaped(k byte) ([]byte, error) {
	p, ok := r.payload(k)
	if !ok {
		return nil, r.malformed(k)
	}
	m := mask(k)
	var v []byte
	for i := 0; i+1 < len(p); i++ {
		c := p[i] ^ m
		if c != 0 {
			v = append(v, c)
			continue
		}
		switch p[i+1] ^ m {
		case 0xff:
			v = append(v, 0)
			i++
		case 0x01:
			r.consume(i + 2)
			return v, nil
		default:
			return nil, r.malformed(k)
		}
	}
	return nil, r.malformed(k)
}

func (r *Reader) unsigned(k byte) (uint64, error) {
	p, ok := r.payload(k)
	if !ok || len(p) < 8 {
		return 0, r.malformed(k)
	}
	v := binary.BigEndian.Uint64(p)
	if k&desc != 0 {
		v = ^v
	}
	r.consume(8)
	return v, nil
}

func (r *Reader) signed(k byte) (int64, error) {
	v, err := r.unsigned(k)
	if err != nil {
		return 0, err
	}
	return unflipSign(v), nil
}

func (r *Reader) instant(k byte) (time.Time, error) {
	p, ok := r.payload(k)
	if !ok || len(p) < 12 {
		return time.Time{}, r.malformed(k)
	}
	sec, ns := binary.BigEndian.Uint64(p), binary.BigEndian.Uint32(p[8:])
	if k&desc != 0 {
		sec, ns = ^sec, ^ns
	}
	if ns >= 1e9 {
		return time.Time{}, r.malformed(k)
	}
	r.consume(12)
	return time.Unix(unflipSign(sec)-yearOne, int64(ns)).UTC(), nil
}

// ReadBytes reads the next component, written by AppendBytes, and returns
// a copy the caller owns.
func (r *Reader) ReadBytes() ([]byte, error) { return r.escaped(kindBytes) }

// ReadString reads the next component, written by AppendString.
func (r *Reader) ReadString() (string, error) {
	v, err := r.escaped(kindString)
	return string(v), err
}

// ReadInt64 reads the next component, written by AppendInt64.
func (r *Reader) ReadInt64() (int64, error) { return r.signed(kindInt64) }

// ReadUint64 reads the next component, written by AppendUint64.
func (r *Reader) ReadUint64() (uint64, error) { return r.unsigned(kindUint64) }

// ReadTime reads the next component, written by AppendTime, and returns
// the instant in UTC.
func (r *Reader) ReadTime() (time.Time, error) { return r.instant(kindTime) }

// ReadBytesDesc reads the next component, written by AppendBytesDesc,
// and returns a copy the caller owns.
func (r *Reader) ReadBytesDesc() ([]byte, error) { return r.escaped(kindBytes | desc) }

// ReadStringDesc reads the next component, written by AppendStringDesc.
func (r *Reader) ReadStringDesc() (string, error) {
	v, err := r.escaped(kindString | desc)
	return string(v), err
}

// ReadInt64Desc reads the next component, written by AppendInt64Desc.
func (r *Reader) ReadInt64Desc() (int64, error) { return r.signed(kindInt64 | desc) }

// ReadUint64Desc reads the next component, written by AppendUint64Desc.
func (r *Reader) ReadUint64Desc() (uint64, error) { return r.unsigned(kindUint64 | desc) }

// ReadTimeDesc reads the next component, written by AppendTimeDesc, and
// returns the instant in UTC.
func (r *Reader) ReadTimeDesc() (time.Time, error) { return r.instant(kindTime | desc) }

// Done reports ErrTrailing when bytes remain, so decoding is exact-length.
func (r *Reader) Done() error {
	if r.off < len(r.b) {
		return fmt.Errorf("%w: %d bytes after %d components", ErrTrailing, len(r.b)-r.off, r.n)
	}
	return nil
}
