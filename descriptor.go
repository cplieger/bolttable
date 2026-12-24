package bolttable

import (
	"cmp"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Descriptor describes a value type: each member's path and its kind, which
// a table's description in the file lists. A stored member this build has
// no place for, or another kind for, refuses an update. Its zero value is
// invalid.
type Descriptor struct{ members map[string]string }

// OpaqueDescriptor returns the descriptor of a value whose members the
// library cannot see, such as an app codec's own encoding. name is 1 to
// 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_' and names
// the layout; any other name answers ErrMisuse. A change of the layout's
// meaning is a codec revision change, never a descriptor change.
func OpaqueDescriptor(name string) (Descriptor, error) {
	if !validOpaqueName(name) {
		return Descriptor{}, fmt.Errorf("%w: opaque descriptor name %q: a name is 1 to 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_'", ErrMisuse, name)
	}
	return Descriptor{members: map[string]string{"": "opaque:" + name}}, nil
}

func validOpaqueName(name string) bool {
	return name != "" && len(name) <= maxFormat && strings.IndexFunc(name, notFormatChar) < 0
}

// SchemaDescriber is implemented by a type with its own JSON or text
// marshalling (json.Marshaler, json.Unmarshaler, encoding.TextMarshaler or
// encoding.TextUnmarshaler) used inside a JSON value. Its result names the
// type's encoding under OpaqueDescriptor's name rules; its members are
// opaque. JSON calls it on the zero value.
type SchemaDescriber interface {
	SchemaDescriptor() string
}

// memberPath is the path of the member name below path: names and "[]" for
// an element, "{}" for a map's value, joined by dots. A name that holds a
// character paths use is quoted.
func memberPath(path, name string) string {
	if name == "" || strings.ContainsAny(name, ".[]{}^\"") {
		name = strconv.Quote(name)
	}
	return below(path, name)
}

func below(path, segment string) string {
	if path == "" {
		return segment
	}
	return path + "." + segment
}

var (
	marshalerType       = reflect.TypeFor[json.Marshaler]()
	unmarshalerType     = reflect.TypeFor[json.Unmarshaler]()
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
	describerType       = reflect.TypeFor[SchemaDescriber]()
)

// fixedLeaves are the library's opaque kinds for types encoding/json
// writes in their own form.
var fixedLeaves = map[reflect.Type]string{
	reflect.TypeFor[time.Time]():       "opaque:time",
	reflect.TypeFor[netip.Addr]():      "opaque:netip.addr",
	reflect.TypeFor[netip.Prefix]():    "opaque:netip.prefix",
	reflect.TypeFor[netip.AddrPort]():  "opaque:netip.addrport",
	reflect.TypeFor[json.Number]():     "opaque:json.number",
	reflect.TypeFor[json.RawMessage](): "raw",
}

// describeJSON describes t as encoding/json writes and reads it.
func describeJSON(t reflect.Type) (Descriptor, error) {
	w := &walker{members: map[string]string{}}
	err := w.walk("", t.String(), t)
	return Descriptor{members: w.members}, err
}

type walker struct {
	members map[string]string
	stack   []reflect.Type // the types with members being walked, outermost first
}

// walk records the member at path, of Go type t, and its descendants;
// gopath is the Go spelling the refusals name.
func (w *walker) walk(path, gopath string, t reflect.Type) error {
	t, null := deref(t)
	kind, inner, err := describeKind(t)
	if err != nil {
		return fmt.Errorf("JSON cannot describe %s (%s): %w", gopath, t, err)
	}
	w.members[path] = null + kind
	if !inner {
		return nil
	}
	if i := slices.Index(w.stack, t); i >= 0 {
		w.members[below(path, "^"+strconv.Itoa(len(w.stack)-i))] = "a level above"
		return nil
	}
	w.stack = append(w.stack, t)
	defer func() { w.stack = w.stack[:len(w.stack)-1] }()
	switch t.Kind() {
	case reflect.Slice, reflect.Array:
		return w.walk(below(path, "[]"), gopath+"[]", t.Elem())
	case reflect.Map:
		return w.walk(below(path, "{}"), gopath+"{}", t.Elem())
	default:
		return w.walkFields(path, gopath, t)
	}
}

// walkFields walks each JSON field of the struct type t at path.
func (w *walker) walkFields(path, gopath string, t reflect.Type) error {
	fields, err := jsonFields(t)
	if err != nil {
		return fmt.Errorf("JSON cannot describe %s.%w", gopath, err)
	}
	for _, f := range fields {
		fpath := gopath + "." + f.goName
		if err := w.walk(memberPath(path, f.name), fpath, f.typ); err != nil {
			return err
		}
	}
	return nil
}

// deref strips t's pointers and answers "?" when encoding/json writes the
// member as null when nil: a pointer, slice, map or interface.
func deref(t reflect.Type) (elem reflect.Type, null string) {
	for t.Kind() == reflect.Pointer {
		null, t = "?", t.Elem()
	}
	switch t.Kind() {
	case reflect.Slice, reflect.Map, reflect.Interface:
		return t, "?"
	default:
		return t, null
	}
}

// describeKind answers t's kind, with a fixed array's length and a map's key
// kind, and whether t has members to walk.
func describeKind(t reflect.Type) (kind string, inner bool, err error) {
	kind, leaf, err := leafKind(t)
	if err != nil || leaf {
		return kind, false, err
	}
	switch t.Kind() {
	case reflect.Slice:
		return "array", true, nil
	case reflect.Array:
		return "array[" + strconv.Itoa(t.Len()) + "]", true, nil
	case reflect.Map:
		key, err := mapKeyKind(t.Key())
		return "map by " + key, true, err
	case reflect.Struct:
		return "object", true, nil
	default:
		return "", false, errors.New("a " + t.Kind().String() + " has no JSON encoding")
	}
}

// leafKind answers the kind of a member with no members of its own.
func leafKind(t reflect.Type) (kind string, leaf bool, err error) {
	if fixed, ok := fixedLeaves[t]; ok {
		return fixed, true, nil
	}
	if ownMarshalling(t) {
		name, err := describedName(t)
		return "opaque:" + name, true, err
	}
	if scalar, ok := scalarKind(t); ok {
		return scalar, true, nil
	}
	switch {
	case t.Kind() == reflect.Interface && t.NumMethod() > 0:
		return "", false, errors.New("encoding/json cannot decode into an interface with methods")
	case t.Kind() == reflect.Interface:
		return "any", true, nil
	case t.Kind() == reflect.Slice && isByteSlice(t):
		return "bytes", true, nil
	}
	return "", false, nil
}

// ownMarshalling reports whether t, or a pointer to it, writes or reads
// its own JSON or text form.
func ownMarshalling(t reflect.Type) bool {
	p := reflect.PointerTo(t)
	for _, i := range []reflect.Type{marshalerType, unmarshalerType, textMarshalerType, textUnmarshalerType} {
		if t.Implements(i) || p.Implements(i) {
			return true
		}
	}
	return false
}

// describedName answers t's SchemaDescriptor result. It checks the type,
// then calls the method by name: deadset cannot follow an assertion on a
// reflected value and keeps every method of the program alive for one.
func describedName(t reflect.Type) (string, error) {
	p := reflect.PointerTo(t)
	if !p.Implements(describerType) {
		return "", errors.New("a type with its own JSON or text form must implement SchemaDescriber")
	}
	name := reflect.New(t).MethodByName("SchemaDescriptor").Call(nil)[0].String()
	if !validOpaqueName(name) {
		return "", fmt.Errorf("SchemaDescriptor answers %q, which is not 1 to 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_'", name)
	}
	return name, nil
}

// scalarKind answers a number, bool or string kind. int and uint are
// recorded at 64 bits on every platform, so one type gives one description
// everywhere.
func scalarKind(t reflect.Type) (string, bool) {
	switch t.Kind() {
	case reflect.Bool:
		return "bool", true
	case reflect.Int, reflect.Int64:
		return "int64", true
	case reflect.Int8, reflect.Int16, reflect.Int32:
		return t.Kind().String(), true
	case reflect.Uint, reflect.Uint64, reflect.Uintptr:
		return "uint64", true
	case reflect.Uint8, reflect.Uint16, reflect.Uint32:
		return t.Kind().String(), true
	case reflect.Float32, reflect.Float64, reflect.String:
		return t.Kind().String(), true
	default:
		return "", false
	}
}

// isByteSlice mirrors encoding/json's base64 case: a slice of a uint8 type
// whose pointer has no marshalling of its own.
func isByteSlice(t reflect.Type) bool {
	if t.Elem().Kind() != reflect.Uint8 {
		return false
	}
	p := reflect.PointerTo(t.Elem())
	return !p.Implements(marshalerType) && !p.Implements(textMarshalerType)
}

// mapKeyKind answers the kind of a map key as encoding/json writes and
// reads it. A key of string kind is written as its string and read
// through UnmarshalText when its pointer has one; a key of another kind is
// written through MarshalText on the value and read through UnmarshalText
// on its pointer when it has them, else as an integer. MarshalJSON is
// never used for a key.
func mapKeyKind(t reflect.Type) (string, error) {
	if fixed, ok := fixedLeaves[t]; ok {
		return fixed, nil
	}
	writesText := t.Kind() != reflect.String && t.Implements(textMarshalerType)
	readsText := reflect.PointerTo(t).Implements(textUnmarshalerType)
	switch {
	case t.Kind() != reflect.String && writesText != readsText:
		return "", errors.New("encoding/json writes a map key through MarshalText on the value and reads it through UnmarshalText on its pointer, and this key has only one of them")
	case readsText:
		name, err := describedName(t)
		if err != nil {
			return "", err
		}
		return "opaque:" + name, nil
	case t.Kind() == reflect.String:
		return "string", nil
	}
	switch t.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		kind, _ := scalarKind(t)
		return kind, nil
	default:
		return "", fmt.Errorf("encoding/json cannot write a map key of kind %s", t.Kind())
	}
}

// jsonField is one member encoding/json writes for a struct.
type jsonField struct {
	typ          reflect.Type
	name, goName string
}

// jsonFields answers the members encoding/json writes for the struct t, those
// of embedded structs among them. It refuses what encoding/json would write
// and not read back, and two fields of one name, of which it would silently
// choose one or none. in holds the structs t is embedded in.
func jsonFields(t reflect.Type, in ...reflect.Type) (fields []jsonField, err error) { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	seen := map[string]bool{}
	for sf := range t.Fields() {
		tag := sf.Tag.Get("json")
		name, options, _ := strings.Cut(tag, ",")
		et := sf.Type
		if et.Kind() == reflect.Pointer {
			et = et.Elem()
		}
		embedded := sf.Anonymous && et.Kind() == reflect.Struct
		var members []jsonField
		switch {
		case tag == "-" || !sf.IsExported() && !embedded:
			continue
		case name != "" && !validTagName(name):
			return nil, fmt.Errorf("%s: its tag name holds a character outside letters, digits and the punctuation encoding/json documents", sf.Name)
		case embedded && !sf.IsExported() && sf.Type.Kind() == reflect.Pointer:
			return nil, fmt.Errorf("%s: encoding/json cannot set an embedded pointer to an unexported struct", sf.Name)
		case embedded && name == "":
			if et == t || slices.Contains(in, et) {
				return nil, fmt.Errorf("%s: a struct embedded in itself", sf.Name)
			}
			if members, err = jsonFields(et, append(in, t)...); err != nil {
				return nil, fmt.Errorf("%s.%w", sf.Name, err)
			}
		case slices.Contains(strings.Split(options, ","), "string"):
			return nil, fmt.Errorf("%s: the string option stores a value inside a JSON string, so its stored kind is not its Go kind", sf.Name)
		default:
			members = []jsonField{{typ: sf.Type, name: cmp.Or(name, sf.Name), goName: sf.Name}}
		}
		for _, m := range members {
			if seen[m.name] {
				return nil, fmt.Errorf("%s: two fields are stored as %q", m.goName, m.name)
			}
			seen[m.name] = true
			fields = append(fields, m)
		}
	}
	return fields, nil
}

// validTagName is encoding/json's documented name rule: Unicode letters,
// digits and ASCII punctuation except quotation marks, backslash and
// comma. Go 1.27's encoding/json, built on encoding/json/v2, names a field
// with any other tag otherwise than its documentation says, so the walk
// refuses such a tag rather than guess.
func validTagName(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if !strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", c) && !unicode.IsLetter(c) && !unicode.IsDigit(c) {
			return false
		}
	}
	return true
}
