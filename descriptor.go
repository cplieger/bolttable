package bolttable

import (
	"cmp"
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Descriptor is the canonical description of a value type's members: what
// a decode and re-encode of a stored value keeps. It is comparable; its
// zero value is invalid.
type Descriptor struct {
	text   string // String's answer, a function of format and bytes
	bytes  string
	format byte
}

// descriptorD1 is the format byte of d1, the encoding and walk of this
// file.
const descriptorD1 byte = 1

// Digest returns "sha256:" and the hex SHA-256 of the descriptor's format
// byte and bytes, or "" for the zero Descriptor.
func (d Descriptor) Digest() string {
	if d.format == 0 {
		return ""
	}
	h := sha256.New()
	h.Write([]byte{d.format})
	h.Write([]byte(d.bytes))
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

// String returns the descriptor's readable form, one member per line in
// path order: the path ("(root)" for the root), its kind, and "len=N" for
// a fixed array, "key=<kind>" for a map, then "omitempty" and "omitzero"
// or "omitzero(IsZero)" as the member's tag sets them; a cycle segment's
// line holds its path alone. The zero Descriptor answers "".
func (d Descriptor) String() string { return d.text }

// OpaqueDescriptor returns the descriptor of a value whose members the
// library cannot see, such as an app codec's own encoding. name is 1 to
// 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_' and names
// the layout; any other name answers ErrMisuse. A change of the layout's
// meaning is a codec revision change, never a descriptor change.
func OpaqueDescriptor(name string) (Descriptor, error) {
	if !validOpaqueName(name) {
		return Descriptor{}, fmt.Errorf("%w: opaque descriptor name %q: a name is 1 to 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_'", ErrMisuse, name)
	}
	return newDescriptor([]member{{kind: "opaque:" + name}}), nil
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

// Path names a member of a JSON value by typed segments. Its zero value is
// the root. It is comparable.
type Path struct{ segs string }

// The segment kinds of a Path's bytes. Each segment is a length, then the
// kind byte and, for a name or a cycle, its payload.
const (
	segName  byte = 'n'
	segElem  byte = 'e'
	segMap   byte = 'm'
	segCycle byte = 'c' // a level count, only inside a descriptor
)

// Member starts a path at the root's member name.
func Member(name string) Path { return Path{}.Member(name) }

// Elem starts a path at the root's slice or array element.
func Elem() Path { return Path{}.Elem() }

// MapValue starts a path at the root's map value.
func MapValue() Path { return Path{}.MapValue() }

// Member appends a member name segment.
func (p Path) Member(name string) Path { return p.with(segName, name) }

// Elem appends a slice or array element segment.
func (p Path) Elem() Path { return p.with(segElem, "") }

// MapValue appends a map value segment.
func (p Path) MapValue() Path { return p.with(segMap, "") }

func (p Path) with(kind byte, payload string) Path {
	b := binary.AppendUvarint([]byte(p.segs), uint64(1+len(payload)))
	b = append(b, kind)
	return Path{segs: string(append(b, payload...))}
}

// segments splits p into its segments, each a kind byte and its payload.
func (p Path) segments() []string {
	var out []string
	for s := p.segs; s != ""; {
		n, w := binary.Uvarint([]byte(s))
		end := w + int(n) //nolint:gosec // G115: with built every length, below len(s)
		out = append(out, s[w:end])
		s = s[end:]
	}
	return out
}

// String returns the printed form: each name quoted by strconv.Quote,
// segments joined by ".", an element "[]", a map value "{}":
// Member("meta").Member("hold") prints "meta"."hold", and
// Member("meta.hold") prints "meta.hold" in quotes, one segment.
func (p Path) String() string {
	segs := p.segments()
	parts := make([]string, len(segs))
	for i, s := range segs {
		switch s[0] {
		case segName:
			parts[i] = strconv.Quote(s[1:])
		case segElem:
			parts[i] = "[]"
		case segMap:
			parts[i] = "{}"
		case segCycle:
			level, _ := binary.Uvarint([]byte(s[1:]))
			parts[i] = "^" + strconv.FormatUint(level, 10)
		}
	}
	return strings.Join(parts, ".")
}

// member is one line of a descriptor.
type member struct {
	path      Path
	kind      string // empty for a cycle segment
	key       string // a map's key kind
	length    int    // a fixed array's length
	fixed     bool   // a fixed array, whose length may be 0
	omitEmpty bool
	omitZero  byte // omitNone, omitPlain or omitIsZero
}

const (
	omitNone byte = iota
	omitPlain
	omitIsZero
)

// newDescriptor encodes members in d1: a count, then per member in path
// order its path, kind, a fixed-array byte and the array's length, key
// kind and two emission bytes, each count and length an unsigned varint
// and each string length-delimited.
func newDescriptor(members []member) Descriptor {
	slices.SortFunc(members, func(a, b member) int { return slices.Compare(a.path.segments(), b.path.segments()) })
	b := binary.AppendUvarint(nil, uint64(len(members)))
	var text strings.Builder
	for _, m := range members {
		b = appendString(b, m.path.segs)
		b = appendString(b, m.kind)
		b = append(b, boolByte(m.fixed))
		b = binary.AppendUvarint(b, uint64(m.length)) //nolint:gosec // G115: an array length is never negative
		b = appendString(b, m.key)
		b = append(b, boolByte(m.omitEmpty), m.omitZero)
		text.WriteString(m.line())
		text.WriteByte('\n')
	}
	return Descriptor{format: descriptorD1, bytes: string(b), text: text.String()}
}

func appendString(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

func boolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}

func (m member) line() string {
	fields := []string{cmp.Or(m.path.String(), "(root)")}
	if m.kind != "" {
		fields = append(fields, m.kind)
	}
	if m.fixed {
		fields = append(fields, "len="+strconv.Itoa(m.length))
	}
	if m.key != "" {
		fields = append(fields, "key="+m.key)
	}
	if m.omitEmpty {
		fields = append(fields, "omitempty")
	}
	switch m.omitZero {
	case omitPlain:
		fields = append(fields, "omitzero")
	case omitIsZero:
		fields = append(fields, "omitzero(IsZero)")
	}
	return strings.Join(fields, " ")
}

var (
	marshalerType       = reflect.TypeFor[json.Marshaler]()
	unmarshalerType     = reflect.TypeFor[json.Unmarshaler]()
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshalerType = reflect.TypeFor[encoding.TextUnmarshaler]()
	describerType       = reflect.TypeFor[SchemaDescriber]()
	isZeroerType        = reflect.TypeFor[interface{ IsZero() bool }]()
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

// walkJSON walks t as encoding/json writes and reads it.
func walkJSON(t reflect.Type) (*walker, error) {
	w := &walker{types: map[string]reflect.Type{}}
	err := w.walk(Path{}, 0, t.String(), t, member{})
	return w, err
}

type walker struct {
	types   map[string]reflect.Type // each member's Go type by path, its pointers kept
	members []member
	stack   []frame // the composite types being walked, outermost first
}

// builtMember is a member of the build's value type with its Go type.
type builtMember struct {
	typ reflect.Type
	member
}

// built answers the walked members with their Go types by path; a cycle
// segment has none.
func (w *walker) built() map[string]builtMember {
	out := make(map[string]builtMember, len(w.members))
	for _, m := range w.members {
		out[m.path.segs] = builtMember{member: m, typ: w.types[m.path.segs]}
	}
	return out
}

type frame struct {
	t     reflect.Type
	depth int
}

// walk records the member at path, of Go type t, and its descendants.
// depth is path's segment count and gopath the Go spelling the refusals
// name; m carries the member's emission policy.
func (w *walker) walk(path Path, depth int, gopath string, t reflect.Type, m member) error {
	m.path = path
	w.types[path.segs] = t
	t, null := deref(t)
	composite, err := describeKind(t, null, &m)
	if err != nil {
		return fmt.Errorf("JSON cannot describe %s (%s): %w", gopath, t, err)
	}
	w.members = append(w.members, m)
	if !composite {
		return nil
	}
	if w.cycle(path, depth, t) {
		return nil
	}
	w.stack = append(w.stack, frame{t: t, depth: depth})
	defer func() { w.stack = w.stack[:len(w.stack)-1] }()
	switch t.Kind() {
	case reflect.Slice, reflect.Array:
		return w.walk(path.Elem(), depth+1, gopath+"[]", t.Elem(), member{})
	case reflect.Map:
		return w.walk(path.MapValue(), depth+1, gopath+"{}", t.Elem(), member{})
	default:
		return w.walkFields(path, depth, gopath, t)
	}
}

// cycle records a cycle member at path and reports true when t is an
// ancestor's type on the walk's stack.
func (w *walker) cycle(path Path, depth int, t reflect.Type) bool {
	for _, f := range slices.Backward(w.stack) {
		if f.t == t {
			level := binary.AppendUvarint(nil, uint64(depth-f.depth)) //nolint:gosec // G115: an ancestor's depth is below depth
			w.members = append(w.members, member{path: path.with(segCycle, string(level))})
			return true
		}
	}
	return false
}

// walkFields walks each JSON field of the struct type t at path.
func (w *walker) walkFields(path Path, depth int, gopath string, t reflect.Type) error {
	fields, bad := jsonFields(t)
	if bad != nil {
		return fmt.Errorf("JSON cannot describe %s.%s: %s", gopath, bad.goName, bad.reason)
	}
	for _, f := range fields {
		fpath := gopath + "." + f.goName
		if f.quoted {
			return fmt.Errorf("JSON cannot describe %s: the string option stores a value inside a JSON string, so its stored kind is not its Go kind", fpath)
		}
		if err := w.walk(path.Member(f.name), depth+1, fpath, f.typ, member{omitEmpty: f.omitEmpty, omitZero: f.omitZero}); err != nil {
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

// The kinds of a member with members of its own.
const (
	kindObject = "object"
	kindArray  = "array"
	kindMap    = "map"
)

// composite reports whether kind, its nullability stripped, has members.
func composite(kind string) bool {
	switch strings.TrimPrefix(kind, "?") {
	case kindObject, kindArray, kindMap:
		return true
	}
	return false
}

// describeKind sets m's kind, and a fixed array's length or a map's key
// kind, and reports whether t has members to walk.
func describeKind(t reflect.Type, null string, m *member) (bool, error) {
	kind, leaf, err := leafKind(t)
	switch {
	case err != nil:
		return false, err
	case leaf:
		m.kind = null + kind
		return false, nil
	}
	switch t.Kind() {
	case reflect.Slice:
		m.kind = null + kindArray
	case reflect.Array:
		m.kind, m.length, m.fixed = null+kindArray, t.Len(), true
	case reflect.Map:
		key, err := mapKeyKind(t.Key())
		if err != nil {
			return false, err
		}
		m.kind, m.key = null+kindMap, key
	case reflect.Struct:
		m.kind = null + kindObject
	default:
		return false, errors.New("a " + t.Kind().String() + " has no JSON encoding")
	}
	return true, nil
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
// recorded at 64 bits on every platform, so one type gives one descriptor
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
	omitEmpty bool
	omitZero  byte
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
		quoted: slices.Contains(options, "string"), omitEmpty: slices.Contains(options, "omitempty"),
		omitZero: omitZeroMode(sf.Type, slices.Contains(options, "omitzero")),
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
			-cmp.Compare(boolByte(a.tagged), boolByte(b.tagged)), slices.Compare(a.index, b.index))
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

// omitZeroMode mirrors encoding/json's omitzero: through an IsZero method
// when t or *t has one, else the zero value.
func omitZeroMode(t reflect.Type, set bool) byte {
	switch {
	case !set:
		return omitNone
	case t.Implements(isZeroerType) || reflect.PointerTo(t).Implements(isZeroerType):
		return omitIsZero
	}
	return omitPlain
}

// decodeD1 reads d1's encoding (newDescriptor's), every path strictly
// ascending; ok is false for bytes that do not split.
func decodeD1(b []byte) ([]member, bool) {
	r := byteReader{b: b}
	n := r.count()
	out := make([]member, 0, n)
	for range n {
		segs := r.bytes()
		m := member{kind: r.str(), fixed: r.flag()}
		length := r.uvarint()
		m.key, m.omitEmpty, m.omitZero = r.str(), r.flag(), r.byte1()
		if r.bad || !validDescriptorPath(segs) || length > math.MaxInt32 || m.omitZero > omitIsZero {
			return nil, false
		}
		m.path, m.length = Path{segs: string(segs)}, int(length)
		if len(out) > 0 && slices.Compare(out[len(out)-1].path.segments(), m.path.segments()) >= 0 {
			return nil, false
		}
		if s := m.path.segments(); len(s) > 0 && s[len(s)-1][0] == segCycle && m != (member{path: m.path}) {
			return nil, false // a cycle marker carries no member fields
		}
		out = append(out, m)
	}
	return out, r.end()
}

// validDescriptorPath reports whether segs split into a descriptor's
// segments: a name, an element, a map value or, last, a cycle level.
func validDescriptorPath(segs []byte) bool {
	r := byteReader{b: segs}
	cycled := false
	for len(r.b) > 0 {
		seg := r.bytes()
		if r.bad || len(seg) == 0 || cycled {
			return false
		}
		cycled = seg[0] == segCycle
		switch seg[0] {
		case segName:
		case segElem, segMap:
			if len(seg) > 1 {
				return false
			}
		case segCycle:
			level := byteReader{b: seg[1:]}
			level.uvarint()
			if !level.end() {
				return false
			}
		default:
			return false
		}
	}
	return !r.bad
}
