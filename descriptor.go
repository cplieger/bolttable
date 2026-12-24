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
	fields, bad := jsonFields(t)
	if bad != nil {
		return fmt.Errorf("JSON cannot describe %s.%s: %s", gopath, bad.goName, bad.reason)
	}
	for _, f := range fields {
		fpath := gopath + "." + f.goName
		if f.quoted {
			return fmt.Errorf("JSON cannot describe %s: the string option stores a value inside a JSON string, so its stored kind is not its Go kind", fpath)
		}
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

// jsonField is one member encoding/json resolves for a struct.
type jsonField struct {
	typ       reflect.Type
	name      string
	goName    string
	hiddenPtr string // the unexported embedded pointer it is promoted through, if any
	index     []int
	tagged    bool
	quoted    bool // the string option
	badName   bool // a tag name outside validTagName's rule
}

// fieldRefusal names a field of a struct the walk cannot describe.
type fieldRefusal struct{ goName, reason string }

// jsonFields resolves t's members by encoding/json's documented rules: tag
// names, embedded structs promoted breadth first, a name held at one depth
// by two untagged fields or two tagged ones dropped.
// It refuses a field whose tag name is outside validTagName's rule, and a
// member promoted through an embedded pointer to an unexported struct,
// which encoding/json writes and cannot allocate to read back.
func jsonFields(t reflect.Type) ([]jsonField, *fieldRefusal) {
	c := fieldCollector{next: []jsonField{{typ: t}}, visited: map[reflect.Type]bool{}}
	for len(c.next) > 0 {
		current := c.next
		c.next, c.nextCount = nil, map[reflect.Type]int{}
		for i := range current {
			if !c.visited[current[i].typ] {
				c.visited[current[i].typ] = true
				c.visit(&current[i])
			}
		}
		c.count = c.nextCount
	}
	if c.badName != "" {
		return nil, &fieldRefusal{c.badName, "its tag name holds a character outside letters, digits and the punctuation encoding/json documents"}
	}
	fields := dominantFields(c.fields)
	for _, f := range fields {
		if f.hiddenPtr != "" {
			return nil, &fieldRefusal{f.hiddenPtr, fmt.Sprintf("encoding/json cannot set an embedded pointer to an unexported struct, so it cannot read back the promoted member %q", f.name)}
		}
	}
	return fields, nil
}

// fieldCollector holds one breadth-first walk of embedded structs.
type fieldCollector struct {
	count, nextCount map[reflect.Type]int // how often each struct of this, and the next, depth is embedded
	visited          map[reflect.Type]bool
	badName          string // the first field whose tag name is outside validTagName
	fields, next     []jsonField
}

func (c *fieldCollector) visit(f *jsonField) {
	for i := range f.typ.NumField() {
		sf := f.typ.Field(i)
		jf, embedded, ok := fieldOf(&sf, append(slices.Clone(f.index), i))
		switch {
		case !ok:
		case embedded != nil:
			c.nextCount[embedded]++
			if c.nextCount[embedded] == 1 {
				c.next = append(c.next, jsonField{
					name: embedded.Name(), index: jf.index, typ: embedded, hiddenPtr: cmp.Or(f.hiddenPtr, jf.hiddenPtr),
				})
			}
		case jf.badName:
			c.badName = cmp.Or(c.badName, jf.goName)
		default:
			jf.hiddenPtr = f.hiddenPtr
			c.fields = append(c.fields, jf)
			// A struct embedded twice at one depth yields each field twice,
			// so dominantFields drops the name as encoding/json does.
			if c.count[f.typ] > 1 {
				c.fields = append(c.fields, jf)
			}
		}
	}
}

// fieldOf answers sf's member, or the struct to explore for an untagged
// embedded struct, and false for a field encoding/json skips.
func fieldOf(sf *reflect.StructField, index []int) (jsonField, reflect.Type, bool) {
	if !sf.IsExported() {
		et := sf.Type
		if et.Kind() == reflect.Pointer {
			et = et.Elem()
		}
		if !sf.Anonymous || et.Kind() != reflect.Struct {
			return jsonField{}, nil, false
		}
	}
	tag := sf.Tag.Get("json")
	if tag == "-" {
		return jsonField{}, nil, false
	}
	name, opts, _ := strings.Cut(tag, ",")
	if name != "" && !validTagName(name) {
		return jsonField{goName: sf.Name, badName: true}, nil, true
	}
	ft := sf.Type
	if ft.Name() == "" && ft.Kind() == reflect.Pointer {
		ft = ft.Elem()
	}
	if name == "" && sf.Anonymous && ft.Kind() == reflect.Struct {
		return jsonField{index: index, hiddenPtr: unexportedPointer(sf)}, ft, true
	}
	options := strings.Split(opts, ",")
	return jsonField{
		typ: sf.Type, name: cmp.Or(name, sf.Name), goName: sf.Name, index: index, tagged: name != "",
		quoted: slices.Contains(options, "string"),
	}, nil, true
}

// unexportedPointer answers sf's name when sf is an unexported pointer,
// which encoding/json cannot allocate, else "".
func unexportedPointer(sf *reflect.StructField) string {
	if sf.IsExported() || sf.Type.Kind() != reflect.Pointer {
		return ""
	}
	return sf.Name
}

// dominantFields keeps, per name, the field encoding/json's dominance rule
// picks: the shallowest, a tagged one before an untagged one at its depth,
// none when two tie.
func dominantFields(fields []jsonField) []jsonField {
	slices.SortFunc(fields, func(a, b jsonField) int {
		return cmp.Or(strings.Compare(a.name, b.name), cmp.Compare(len(a.index), len(b.index)),
			taggedFirst(a.tagged, b.tagged), slices.Compare(a.index, b.index))
	})
	out := fields[:0]
	for i := 0; i < len(fields); {
		j := i + 1
		for j < len(fields) && fields[j].name == fields[i].name {
			j++
		}
		if j-i == 1 || len(fields[i].index) < len(fields[i+1].index) || fields[i].tagged != fields[i+1].tagged {
			out = append(out, fields[i])
		}
		i = j
	}
	slices.SortFunc(out, func(a, b jsonField) int { return slices.Compare(a.index, b.index) })
	return out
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

func taggedFirst(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	}
	return 1
}
