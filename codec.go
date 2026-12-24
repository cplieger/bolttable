package bolttable

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
)

// KeyCodec lays a table's keys out as bytes. The byte order is the order
// Scan visits. AppendKey must be canonical: for every b that ParseKey
// accepts, AppendKey(nil, ParseKey(b)) equals b, so one K names one stored
// key. ParseKey receives a copy it may keep. A codec value is shared by
// every transaction of every open, so it must be safe for concurrent use.
type KeyCodec[K any] interface {
	// Format names the layout. A layout that changes gets another name, and the
	// table the next form with a step: 1 to 128 bytes of lowercase ASCII
	// letters, digits, '.', '-' and '_', "bolttable." only for the
	// library's own codecs.
	Format() string
	AppendKey(dst []byte, k K) []byte
	ParseKey(b []byte) (K, error)
}

// Codec encodes a table's values. Append must be deterministic: a Put
// whose encoding equals the stored bytes writes nothing. Decode receives a
// copy it may keep and must decode into the zero value it is given. A
// codec value is shared by every transaction of every open, so it must be
// safe for concurrent use.
type Codec[V any] interface {
	// Format names the encoding, under KeyCodec.Format's rules. Decode may learn
	// to read more under one name; Append never writes anything new under it.
	Format() string
	Append(dst []byte, v *V) ([]byte, error)
	Decode(b []byte, v *V) error
	// Schema describes what a decode and re-encode of a stored value keeps.
	Schema() Descriptor
}

// JSON returns a Codec over encoding/json with format "bolttable.json".
// It describes V's type graph when called; DefineTable refuses it with
// ErrMisuse when V holds a channel, function or complex number, a field
// with the string option or a malformed tag name, a map key or interface
// encoding/json cannot write and read back, or a type with its own JSON or
// text form that does not implement SchemaDescriber. time.Time, the types of
// net/netip, json.Number and json.RawMessage are known and need nothing. Decode reads an
// interface member's numbers as json.Number, so a rewrite never rounds
// one, and refuses data after the value.
func JSON[V any]() Codec[V] {
	t := reflect.TypeFor[V]()
	desc, err := describeJSON(t)
	return jsonCodec[V]{desc: desc, descErr: err}
}

// jsonCodec is JSON's codec.
type jsonCodec[V any] struct {
	descErr error
	desc    Descriptor
}

func (jsonCodec[V]) Format() string       { return "bolttable.json" }
func (c jsonCodec[V]) Schema() Descriptor { return c.desc }

func (jsonCodec[V]) Append(dst []byte, v *V) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return append(dst, b...), nil
}

func (jsonCodec[V]) Decode(b []byte, v *V) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("bolttable: data after the JSON value")
	}
	return nil
}

const (
	maxFormat     = 128
	maxRevision   = 64
	libraryPrefix = "bolttable."
)

// checkFormat answers the rule an app-supplied format breaks, or "".
func checkFormat(f string) string {
	switch {
	case f == "" || len(f) > maxFormat || strings.IndexFunc(f, notFormatChar) >= 0:
		return "a format is 1 to 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_'"
	case strings.HasPrefix(f, libraryPrefix):
		return "a format starting \"bolttable.\" belongs to the library's own codecs"
	}
	return ""
}

func notFormatChar(r rune) bool {
	return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '.' && r != '-' && r != '_'
}

// checkRevision answers the rule a declared revision breaks, or "".
func checkRevision(r string) string {
	if len(r) > maxRevision || strings.IndexFunc(r, notRevisionChar) >= 0 {
		return "a revision is 0 to 64 bytes of ASCII letters, digits, '.', '-' and '_'"
	}
	return ""
}

func notRevisionChar(r rune) bool {
	return notFormatChar(r) && (r < 'A' || r > 'Z')
}

// checkKeyCodec answers why DefineTable refuses k, or "". The class is the
// dynamic type alone: an app type embedding a library codec inherits its
// methods, unexported ones included, so only a type switch tells them apart.
func checkKeyCodec[K any](k KeyCodec[K]) string {
	switch c := any(k).(type) {
	case nil:
		return "the key codec is nil"
	case Uint64Key, BytesKey, StringKey, Int64Key:
		return ""
	case orderedKey[K]:
		if c.appendKey == nil || c.parseKey == nil {
			return "OrderedKey needs both functions"
		}
		return codecRule("key", c.format)
	}
	return codecRule("key", k.Format())
}

// checkValueCodec answers why DefineTable refuses v, or "".
func checkValueCodec[V any](v Codec[V]) string {
	switch c := any(v).(type) {
	case nil:
		return "the value codec is nil"
	case jsonCodec[V]:
		if c.descErr != nil {
			return c.descErr.Error()
		}
		return ""
	}
	if len(v.Schema().members) == 0 {
		return "the value codec's Schema answers the zero Descriptor, which describes nothing"
	}
	return codecRule("value", v.Format())
}

// codecRule checks an app-supplied format.
func codecRule(which, format string) string {
	if r := checkFormat(format); r != "" {
		return fmt.Sprintf("%s codec format %q: %s", which, format, r)
	}
	return ""
}
