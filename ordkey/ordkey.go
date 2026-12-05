// Package ordkey encodes order-preserving, unambiguous tuple keys. Each
// Append call adds one self-delimiting component; a tuple's bytes sort as
// the tuple does, component by component, and a shorter tuple sorts before
// every longer tuple it is a prefix of. No length prefix precedes a
// variable field. No call mutates its input.
package ordkey

import (
	"errors"
	"time"
)

var (
	// ErrMalformed reports a component of another kind or direction than
	// the Read method asked for, or one whose bytes no Append call writes.
	ErrMalformed = errors.New("ordkey: malformed component")

	// ErrTrailing reports bytes left after the last component Done expected.
	ErrTrailing = errors.New("ordkey: trailing bytes")
)

// AppendBytes appends b as one component. Embedded zero bytes keep order.
func AppendBytes(dst, b []byte) []byte { return dst }

// AppendString appends s as one component, byte for byte; s need not be
// valid UTF-8.
func AppendString(dst []byte, s string) []byte { return dst }

// AppendInt64 appends v so that negative values sort before positive ones.
func AppendInt64(dst []byte, v int64) []byte { return dst }

// AppendUint64 appends v in numeric order.
func AppendUint64(dst []byte, v uint64) []byte { return dst }

// AppendTime appends t's instant over the full time.Time range. Its
// location and monotonic reading are not kept: two Times for one instant
// encode alike.
func AppendTime(dst []byte, t time.Time) []byte { return dst }

// AppendBytesDesc appends b as one component that sorts in reverse byte
// order. Only ReadBytesDesc reads it.
func AppendBytesDesc(dst, b []byte) []byte { return dst }

// AppendStringDesc appends s as one component that sorts in reverse byte
// order. Only ReadStringDesc reads it.
func AppendStringDesc(dst []byte, s string) []byte { return dst }

// AppendInt64Desc appends v so that larger values sort first. Only
// ReadInt64Desc reads it.
func AppendInt64Desc(dst []byte, v int64) []byte { return dst }

// AppendUint64Desc appends v so that larger values sort first. Only
// ReadUint64Desc reads it.
func AppendUint64Desc(dst []byte, v uint64) []byte { return dst }

// AppendTimeDesc appends t's instant so that later instants sort first,
// over the full time.Time range, keeping neither location nor monotonic
// reading. Only ReadTimeDesc reads it.
func AppendTimeDesc(dst []byte, t time.Time) []byte { return dst }

// PrefixEnd returns the smallest key above every key that starts with
// prefix, for a [prefix, PrefixEnd(prefix)) range. It returns nil when no
// such key exists (prefix is empty or all 0xff), meaning the range has no
// upper bound. It never modifies prefix.
func PrefixEnd(prefix []byte) []byte { return nil }

// Reader decodes components in the order they were appended. Each Read
// method refuses a component of another kind or direction, or a malformed
// one, with an error wrapping ErrMalformed, and then consumes nothing.
// A Reader never modifies the bytes it reads.
type Reader struct {
	b   []byte
	off int
	n   int
}

// NewReader returns a Reader over b. It does not copy b; the caller keeps b
// unchanged while the Reader is in use.
func NewReader(b []byte) *Reader { return &Reader{b: b} }

// ReadBytes reads the next component, written by AppendBytes, and returns
// a copy the caller owns.
func (r *Reader) ReadBytes() ([]byte, error) { return nil, ErrMalformed }

// ReadString reads the next component, written by AppendString.
func (r *Reader) ReadString() (string, error) { return "", ErrMalformed }

// ReadInt64 reads the next component, written by AppendInt64.
func (r *Reader) ReadInt64() (int64, error) { return 0, ErrMalformed }

// ReadUint64 reads the next component, written by AppendUint64.
func (r *Reader) ReadUint64() (uint64, error) { return 0, ErrMalformed }

// ReadTime reads the next component, written by AppendTime, and returns
// the instant in UTC.
func (r *Reader) ReadTime() (time.Time, error) { return time.Time{}, ErrMalformed }

// ReadBytesDesc reads the next component, written by AppendBytesDesc,
// and returns a copy the caller owns.
func (r *Reader) ReadBytesDesc() ([]byte, error) { return nil, ErrMalformed }

// ReadStringDesc reads the next component, written by AppendStringDesc.
func (r *Reader) ReadStringDesc() (string, error) { return "", ErrMalformed }

// ReadInt64Desc reads the next component, written by AppendInt64Desc.
func (r *Reader) ReadInt64Desc() (int64, error) { return 0, ErrMalformed }

// ReadUint64Desc reads the next component, written by AppendUint64Desc.
func (r *Reader) ReadUint64Desc() (uint64, error) { return 0, ErrMalformed }

// ReadTimeDesc reads the next component, written by AppendTimeDesc, and
// returns the instant in UTC.
func (r *Reader) ReadTimeDesc() (time.Time, error) { return time.Time{}, ErrMalformed }

// Done reports ErrTrailing when bytes remain, so decoding is exact-length.
func (r *Reader) Done() error { return nil }
