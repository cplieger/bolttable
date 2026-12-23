package bolttable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/cplieger/bolttable/v2/ordkey"
)

// Uint64Key encodes a uint64 as its 8 big-endian bytes, which sort
// numerically. Format "bolttable.uint64", revision "1". ParseKey refuses
// any other length.
type Uint64Key struct{}

// Format answers the layout's name.
func (Uint64Key) Format() string { return libraryPrefix + "uint64" }

// Revision answers "1".
func (Uint64Key) Revision() string { return "1" }

// AppendKey appends k's encoding to dst.
func (Uint64Key) AppendKey(dst []byte, k uint64) []byte { return binary.BigEndian.AppendUint64(dst, k) }

// ParseKey decodes b, refusing any other layout.
func (Uint64Key) ParseKey(b []byte) (uint64, error) {
	if len(b) != 8 {
		return 0, fmt.Errorf("bolttable: a uint64 key of %d bytes, not 8", len(b))
	}
	return binary.BigEndian.Uint64(b), nil
}

// BytesKey stores a []byte key as is. Format "bolttable.bytes", revision
// "1". An empty key is refused at the write with ErrEmptyKey.
type BytesKey struct{}

// Format answers the layout's name.
func (BytesKey) Format() string { return libraryPrefix + "bytes" }

// Revision answers "1".
func (BytesKey) Revision() string { return "1" }

// AppendKey appends k to dst.
func (BytesKey) AppendKey(dst, k []byte) []byte { return append(dst, k...) }

// ParseKey answers b itself; every byte string is a key.
func (BytesKey) ParseKey(b []byte) ([]byte, error) { return b, nil }

// StringKey encodes a string as one ordkey string component, so the empty
// string is a valid key. Format "bolttable.string", revision "1".
type StringKey struct{}

// Format answers the layout's name.
func (StringKey) Format() string { return libraryPrefix + "string" }

// Revision answers "1".
func (StringKey) Revision() string { return "1" }

// AppendKey appends k's encoding to dst.
func (StringKey) AppendKey(dst []byte, k string) []byte { return ordkey.AppendString(dst, k) }

// ParseKey decodes b, refusing any other layout.
func (StringKey) ParseKey(b []byte) (string, error) { return parseOne(b, (*ordkey.Reader).ReadString) }

// Int64Key encodes an int64 as one ordkey int64 component. Format
// "bolttable.int64", revision "1".
type Int64Key struct{}

// Format answers the layout's name.
func (Int64Key) Format() string { return libraryPrefix + "int64" }

// Revision answers "1".
func (Int64Key) Revision() string { return "1" }

// AppendKey appends k's encoding to dst.
func (Int64Key) AppendKey(dst []byte, k int64) []byte { return ordkey.AppendInt64(dst, k) }

// ParseKey decodes b, refusing any other layout.
func (Int64Key) ParseKey(b []byte) (int64, error) { return parseOne(b, (*ordkey.Reader).ReadInt64) }

// TimeKey encodes a time.Time as one ordkey time component: the instant,
// with no location. Format "bolttable.time", revision "1". ParseKey
// answers the instant in UTC.
type TimeKey struct{}

// Format answers the layout's name.
func (TimeKey) Format() string { return libraryPrefix + "time" }

// Revision answers "1".
func (TimeKey) Revision() string { return "1" }

// AppendKey appends k's encoding to dst.
func (TimeKey) AppendKey(dst []byte, k time.Time) []byte { return ordkey.AppendTime(dst, k) }

// ParseKey decodes b, refusing any other layout.
func (TimeKey) ParseKey(b []byte) (time.Time, error) { return parseOne(b, (*ordkey.Reader).ReadTime) }

// parseOne reads exactly one component of b.
func parseOne[K any](b []byte, read func(*ordkey.Reader) (K, error)) (K, error) {
	r := ordkey.NewReader(b)
	k, err := read(r)
	if err == nil {
		err = r.Done()
	}
	if err != nil {
		var zero K
		return zero, err
	}
	return k, nil
}

// OrderedKeyOptions names an app's tuple layout.
type OrderedKeyOptions struct {
	// Format is the app's stable name for the layout, in reverse-DNS form
	// ("dev.cplieger.subflux.cue"). A format starting "bolttable." is
	// refused.
	Format string
	// Revision is the app's revision of the layout; the codec reports it
	// joined to "o1", ordkey's layout. Empty is a valid first revision.
	Revision string
}

// OrderedKey makes an app's tuple layout a key codec. appendKey writes the
// key's components with ordkey's appenders; parseKey reads the same
// components in the same order. ParseKey runs parseKey over a Reader on a
// copy of the key the library owns, so parseKey may keep the Reader and
// what it read, then answers ordkey.ErrTrailing when bytes remain.
// DefineTable refuses a nil function, and a format or revision outside
// the rules.
func OrderedKey[K any](o OrderedKeyOptions,
	appendKey func(dst []byte, k K) []byte,
	parseKey func(r *ordkey.Reader) (K, error),
) KeyCodec[K] {
	return orderedKey[K]{format: o.Format, revision: o.Revision, appendKey: appendKey, parseKey: parseKey}
}

// orderedKey is OrderedKey's codec; revision is the app's part of its
// revision.
type orderedKey[K any] struct {
	appendKey func(dst []byte, k K) []byte
	parseKey  func(r *ordkey.Reader) (K, error)
	format    string
	revision  string
}

func (c orderedKey[K]) Format() string                   { return c.format }
func (c orderedKey[K]) Revision() string                 { return c.revision + "+o1" }
func (c orderedKey[K]) AppendKey(dst []byte, k K) []byte { return c.appendKey(dst, k) }

func (c orderedKey[K]) ParseKey(b []byte) (K, error) {
	return parseOne(bytes.Clone(b), c.parseKey)
}
