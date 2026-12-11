package bolttable

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
)

// KeyCodec lays a table's keys out as bytes. The byte order is the order
// Scan visits. AppendKey must be canonical: for every b that ParseKey
// accepts, AppendKey(nil, ParseKey(b)) equals b, so one K names one stored
// key. ParseKey receives a copy it may keep. A codec value is shared by
// every transaction of every open, so it must be safe for concurrent use.
type KeyCodec[K any] interface {
	// Format names the layout for good: 1 to 128 bytes of lowercase ASCII
	// letters, digits, '.', '-' and '_', "bolttable." only for the
	// library's own codecs.
	Format() string
	// Revision changes whenever AppendKey's bytes or ParseKey's accepted
	// keys change, and is compared for equality only: 0 to 64 bytes of
	// ASCII letters, digits, '.', '-' and '_'.
	Revision() string
	AppendKey(dst []byte, k K) []byte
	ParseKey(b []byte) (K, error)
}

// Codec encodes a table's values. Append must be deterministic: a Put
// whose encoding equals the stored bytes writes nothing. Decode receives a
// copy it may keep and must decode into the zero value it is given. A
// codec value is shared by every transaction of every open, so it must be
// safe for concurrent use.
type Codec[V any] interface {
	// Format names the encoding for good, under KeyCodec.Format's rules.
	Format() string
	// Revision freezes Append's forms and their meaning: Decode may learn
	// more forms under it, Append never emits a new one. It follows
	// KeyCodec.Revision's rules.
	Revision() string
	Append(dst []byte, v *V) ([]byte, error)
	Decode(b []byte, v *V) error
	// Schema describes what a decode and re-encode of a stored value keeps.
	Schema() Descriptor
}

// JSONOptions configures JSON.
type JSONOptions struct {
	// Revision is the app's revision of the encoding. The codec's own
	// Revision is this value joined to "j1", the library's revision of its
	// JSON encoding: "a" reports "a+j1". Empty is a valid first revision.
	Revision string
	// Dropped lists the members removed for good from the table's values.
	// DefineTable answers ErrMisuse for the root Path, an empty name
	// segment or Revision, a repeated Dropped, and, under the codec's own
	// Revision, a path the type declares (names folded as encoding/json
	// folds them) or one whose prefix is neither an object, slice or map of
	// the type nor another Dropped of that revision.
	Dropped []Dropped
}

// JSON returns a Codec over encoding/json with format "bolttable.json",
// which encodes v.Canonical() in place of *v when V implements Canonical.
// It describes V's type graph when called; DefineTable refuses it with
// ErrMisuse when V holds a channel, function or complex number, a field
// with the string option or a malformed tag name, a map key or interface
// encoding/json cannot write and read back, or a type with its own JSON or
// text form that does not implement SchemaDescriber. Decode reads an
// interface member's numbers as json.Number and refuses trailing data.
func JSON[V any](o JSONOptions) Codec[V] {
	w, err := walkJSON(reflect.TypeFor[V]())
	_, canonical := any(*new(V)).(Canonical[V])
	c := jsonCodec[V]{revision: o.Revision, descErr: err, dropped: slices.Clone(o.Dropped), canonical: canonical}
	if err == nil {
		c.built = w.built()
		c.desc = newDescriptor(w.members)
	}
	return c
}

// Canonical is a value type with one canonical form per meaning, which
// JSON[V] encodes. Canonical returns a new value and never mutates the
// receiver's memory, nor a slice, map or pointer the receiver reaches.
// V implements it with a value receiver; a Canonical declared on *V is
// not detected. A change to what it returns changes an emitted form, so
// it takes a new JSONOptions.Revision. A GoldenValues case of such a V is
// written in canonical form, since its recorded bytes decode to the case.
type Canonical[V any] interface {
	Canonical() V
}

// jsonCodec is JSON's codec; revision is the app's part of its revision.
type jsonCodec[V any] struct {
	descErr   error
	built     map[string]builtMember
	revision  string
	desc      Descriptor
	dropped   []Dropped
	canonical bool
}

func (jsonCodec[V]) Format() string       { return "bolttable.json" }
func (c jsonCodec[V]) Revision() string   { return c.revision + "+j1" }
func (c jsonCodec[V]) Schema() Descriptor { return c.desc }

func (c jsonCodec[V]) Append(dst []byte, v *V) ([]byte, error) {
	if c.canonical && v != nil {
		w := any(*v).(Canonical[V]).Canonical() //nolint:errcheck // JSON sets canonical only when V implements Canonical[V]
		v = &w
	}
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

// checkRevision answers the rule a declared revision breaks, or "". A
// library codec reports the declared revision joined to its own with '+',
// which this rule keeps out of every declared one, so the join is
// unambiguous.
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
	case Uint64Key, BytesKey, StringKey, Int64Key, TimeKey:
		return ""
	case orderedKey[K]:
		if c.appendKey == nil || c.parseKey == nil {
			return "OrderedKey needs both functions"
		}
		return codecRule("key", c.format, c.revision)
	}
	return codecRule("key", k.Format(), k.Revision())
}

// checkValueCodec answers why DefineTable refuses v, or "".
func checkValueCodec[V any](v Codec[V]) string {
	switch c := any(v).(type) {
	case nil:
		return "the value codec is nil"
	case blobCodec:
		return ""
	case jsonCodec[V]:
		if c.descErr != nil {
			return c.descErr.Error()
		}
		if r := checkRevision(c.revision); r != "" {
			return fmt.Sprintf("value codec revision %q: %s", c.revision, r)
		}
		members, _ := decodeD1([]byte(c.desc.bytes))
		return checkDropped(members, c.Revision(), c.dropped)
	}
	if v.Schema() == (Descriptor{}) {
		return "the value codec's Schema answers the zero Descriptor, which describes nothing"
	}
	return codecRule("value", v.Format(), v.Revision())
}

// codecRule checks an app-supplied format and declared revision.
func codecRule(which, format, revision string) string {
	if r := checkFormat(format); r != "" {
		return fmt.Sprintf("%s codec format %q: %s", which, format, r)
	}
	if r := checkRevision(revision); r != "" {
		return fmt.Sprintf("%s codec revision %q: %s", which, revision, r)
	}
	return ""
}
