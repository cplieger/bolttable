package settings

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cplieger/bolttable/v2"
)

// Secret is a text that can be set and replaced, never read back. An answer
// says {"set":true} or {}. What is sent back like that, or left out, leaves it
// as it is; {"value":"..."} sets it and {"clear":true} removes it.
//
// It prints and logs without its text.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type Secret struct {
	Set   bool    `json:"set,omitempty"`
	Value *string `json:"value,omitempty"`
	Clear bool    `json:"clear,omitempty"`
}

// NewSecret is a Secret with the text s.
func NewSecret(s string) Secret { return Secret{Set: true, Value: &s} }

// Text is the secret's text, "" when it is not set.
func (s Secret) Text() string {
	if s.Value == nil {
		return ""
	}
	return *s.Value
}

func (s Secret) String() string {
	if s.Set {
		return "(set)"
	}
	return "(not set)"
}

// GoString is String, so no way of printing shows the text.
func (s Secret) GoString() string { return s.String() }

// LogValue is String.
func (s Secret) LogValue() slog.Value { return slog.StringValue(s.String()) }

// Enum is a text type with a fixed list of words.
type Enum interface{ Values() []string }

var (
	secretType = reflect.TypeFor[Secret]()
	enumType   = reflect.TypeFor[Enum]()
)

// member is a field of a section's struct as JSON names it.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type member struct {
	reflect.StructField
	name string
}

func members(t reflect.Type) []member {
	var out []member
	for f := range t.Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct {
			for _, m := range members(f.Type) {
				m.Index = append(slices.Clone(f.Index), m.Index...)
				out = append(out, m)
			}
			continue
		}
		if f.IsExported() && name != "-" {
			out = append(out, member{f, name})
		}
	}
	return out
}

// declared refuses a type whose fields this package cannot keep right.
func declared[T any]() error {
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		return fmt.Errorf("%s is no struct", t)
	}
	return checkType(t, map[reflect.Type]bool{})
}

func checkType(t reflect.Type, seen map[reflect.Type]bool) error { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	switch t.Kind() {
	case reflect.Slice, reflect.Map, reflect.Array, reflect.Pointer:
		return checkType(t.Elem(), seen)
	case reflect.Struct:
	default:
		return nil
	}
	if seen[t] || t == secretType {
		return nil
	}
	seen[t] = true
	all := members(t)
	for _, m := range all {
		_, opts, _ := strings.Cut(m.Tag.Get("json"), ",")
		switch {
		case m.name == "":
			return fmt.Errorf("%s.%s has no json name", t, m.Name)
		case strings.Contains(opts, "omit") && m.Type != secretType:
			return fmt.Errorf("%s.%s: a field left out reads as its default, so omitempty and omitzero lose a value", t, m.Name)
		}
		for _, bound := range []string{"min", "max"} {
			if v, ok := m.Tag.Lookup(bound); ok {
				if _, err := strconv.ParseInt(v, 10, 64); err != nil {
					return fmt.Errorf("%s.%s: %s is no whole number", t, m.Name, bound)
				}
			}
		}
		if m.Type == secretType {
			for _, name := range targets(m) {
				if !slices.ContainsFunc(all, func(o member) bool { return o.name == name && o.name != m.name }) {
					return fmt.Errorf("%s.%s is for %q, which is no field beside it", t, m.Name, name)
				}
			}
		}
		if err := checkType(m.Type, seen); err != nil {
			return err
		}
	}
	return nil
}

// targets are the fields beside the secret m that say where it is sent.
func targets(m member) []string { //nolint:gocritic // hugeParam: a copy a call is cheap beside the reading
	return strings.FieldsFunc(m.Tag.Get("for"), func(r rune) bool { return r == ',' || r == ' ' })
}

func below(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

// id is the entry's own id, a text field named id; ok is false for a type
// without one.
func id(v reflect.Value) (reflect.Value, bool) {
	if v.Kind() != reflect.Struct || v.Type() == secretType {
		return reflect.Value{}, false
	}
	for _, m := range members(v.Type()) {
		if m.name == "id" && m.Type.Kind() == reflect.String {
			return v.FieldByIndex(m.Index), true
		}
	}
	return reflect.Value{}, false
}

// entry answers the element of list whose id is that of v.
func entry(list, v reflect.Value) reflect.Value {
	want, ok := id(v)
	if !ok || !list.IsValid() || want.String() == "" {
		return reflect.Value{}
	}
	for i := range list.Len() {
		if have, _ := id(list.Index(i)); have.String() == want.String() {
			return list.Index(i)
		}
	}
	return reflect.Value{}
}

// pass merges a sent value with the stored one.
type pass struct {
	faults    Faults
	missing   []string
	keep      bool // a stored secret may go to a changed address
	importing bool // a secret that cannot stay is missing, not a fault
}

func (p *pass) merge(old, next any) {
	p.value("", reflect.ValueOf(old).Elem(), reflect.ValueOf(next).Elem())
}

func (p *pass) value(path string, old, next reflect.Value) { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	if next.Type() == secretType { // in a list or a map
		p.secret(path, old, next, !old.IsValid())
		return
	}
	switch next.Kind() {
	case reflect.Struct:
		moved := movedSecrets(old, next) // before any of them is settled, as they were sent
		for _, m := range members(next.Type()) {
			var was reflect.Value
			if old.IsValid() {
				was = old.FieldByIndex(m.Index)
			}
			at := below(path, m.name)
			if m.Type != secretType {
				p.value(at, was, next.FieldByIndex(m.Index))
				continue
			}
			p.secret(at, was, next.FieldByIndex(m.Index), moved[m.name])
		}
	case reflect.Slice:
		seen := map[string]bool{}
		for i := range next.Len() {
			e := next.Index(i)
			was := entry(old, e)
			at := path + "[" + strconv.Itoa(i) + "]"
			if own, ok := id(e); ok {
				if own.String() == "" {
					own.SetString(strings.ToLower(rand.Text()[:10]))
				}
				if seen[own.String()] {
					p.faults = append(p.faults, Fault{Path: at + ".id", Code: "repeated"})
				}
				seen[own.String()] = true
			}
			p.value(at, was, e)
		}
	case reflect.Map:
		for _, k := range next.MapKeys() {
			var was reflect.Value
			if old.IsValid() {
				was = old.MapIndex(k)
			}
			e := reflect.New(next.Type().Elem()).Elem() // a map's element cannot be set in place
			e.Set(next.MapIndex(k))
			p.value(below(path, k.String()), was, e)
			next.SetMapIndex(k, e)
		}
	case reflect.Pointer:
		if !next.IsNil() {
			var was reflect.Value
			if old.IsValid() && !old.IsNil() {
				was = old.Elem()
			}
			p.value(path, was, next.Elem())
		}
	}
}

// movedSecrets names the secrets in the struct next that would go to another
// address than the stored ones in old, all of them for something new.
func movedSecrets(old, next reflect.Value) map[string]bool {
	moved := map[string]bool{}
	all := members(next.Type())
	for _, m := range all {
		if m.Type != secretType {
			continue
		}
		moved[m.name] = !old.IsValid()
		for _, o := range all {
			if old.IsValid() && slices.Contains(targets(m), o.name) && differs(old.FieldByIndex(o.Index), next.FieldByIndex(o.Index)) {
				moved[m.name] = true
			}
		}
	}
	return moved
}

// differs reports whether the field next, as it was sent for the stored old, is
// another value. A secret that is only marked as set, or left out, is the
// stored one.
func differs(old, next reflect.Value) bool {
	if next.Type() != secretType {
		return !reflect.DeepEqual(old.Interface(), next.Interface())
	}
	was, _ := reflect.TypeAssert[Secret](old)
	sent, _ := reflect.TypeAssert[Secret](next)
	switch {
	case sent.Clear:
		return was.Set
	case sent.Value != nil:
		return *sent.Value != was.Text()
	}
	return false
}

// secret settles one secret: moved says that it would go to another address
// than the stored one, or belongs to something new.
func (p *pass) secret(path string, old, next reflect.Value, moved bool) {
	n, _ := reflect.TypeAssert[Secret](next)
	var was Secret
	if old.IsValid() {
		was, _ = reflect.TypeAssert[Secret](old)
	}
	out := Secret{}
	switch {
	case n.Clear:
	case n.Value != nil && *n.Value != "":
		out = NewSecret(*n.Value)
	case n.Value != nil: // an empty one clears
	case was.Set && (!moved || p.keep):
		out = was
	case was.Set || n.Set:
		if p.importing {
			p.missing = append(p.missing, path)
		} else {
			p.faults = append(p.faults, Fault{Path: path, Code: "secret_needed"})
		}
	}
	next.Set(reflect.ValueOf(out))
}

// fixed refuses a changed value in a field the environment fixes.
func (p *pass) fixed(old, next any, paths []string) {
	if len(paths) == 0 {
		return
	}
	for _, d := range changes(old, next) {
		for _, f := range paths {
			if d.Path == f || strings.HasPrefix(d.Path, f+".") || strings.HasPrefix(d.Path, f+"[") {
				p.faults = append(p.faults, Fault{Path: d.Path, Code: "fixed"})
				break
			}
		}
	}
}

// limits checks every field of *v against its tags and words.
func limits(v any) (out Faults) { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	var walk func(path string, v reflect.Value, tag reflect.StructTag)
	walk = func(path string, v reflect.Value, tag reflect.StructTag) {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return
			}
			v = v.Elem()
		}
		if v.Type() == secretType {
			s, _ := reflect.TypeAssert[Secret](v)
			if s.Set {
				bounded(&out, path, int64(utf8.RuneCountInString(s.Text())), tag)
			}
			return
		}
		if e, ok := reflect.TypeAssert[Enum](v); ok && v.Kind() == reflect.String {
			if words := e.Values(); !slices.Contains(words, v.String()) {
				out = append(out, Fault{Path: path, Code: "not_allowed", Allowed: words})
			}
			return
		}
		switch v.Kind() {
		case reflect.Struct:
			for _, m := range members(v.Type()) {
				walk(below(path, m.name), v.FieldByIndex(m.Index), m.Tag)
			}
		case reflect.Slice:
			bounded(&out, path, int64(v.Len()), tag)
			for i := range v.Len() {
				walk(path+"["+strconv.Itoa(i)+"]", v.Index(i), "")
			}
		case reflect.Map:
			bounded(&out, path, int64(v.Len()), tag)
			for _, k := range v.MapKeys() {
				walk(below(path, k.String()), v.MapIndex(k), "")
			}
		case reflect.String:
			bounded(&out, path, int64(utf8.RuneCountInString(v.String())), tag)
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			bounded(&out, path, v.Int(), tag)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			bounded(&out, path, int64(min(v.Uint(), 1<<62)), tag)
		case reflect.Float64:
			lo, hi := bounds(tag)
			if lo != nil && v.Float() < float64(*lo) || hi != nil && v.Float() > float64(*hi) {
				out = append(out, Fault{Path: path, Code: "out_of_range", Min: lo, Max: hi})
			}
		}
	}
	walk("", reflect.ValueOf(v).Elem(), "")
	return out
}

func bounds(tag reflect.StructTag) (lo, hi *int64) {
	read := func(name string) *int64 {
		n, err := strconv.ParseInt(tag.Get(name), 10, 64)
		if err != nil {
			return nil
		}
		return &n
	}
	return read("min"), read("max")
}

func bounded(out *Faults, path string, n int64, tag reflect.StructTag) {
	if lo, hi := bounds(tag); lo != nil && n < *lo || hi != nil && n > *hi {
		*out = append(*out, Fault{Path: path, Code: "out_of_range", Min: lo, Max: hi})
	}
}

// changes lists what differs between two values, field by field; the entries
// of a list with ids are compared by id.
func changes(old, next any) []SettingsChange { //nolint:gocognit // one pass whose steps stand in the order they happen
	out := []SettingsChange{}
	var walk func(path string, a, b reflect.Value)
	walk = func(path string, a, b reflect.Value) {
		if a.Type() == secretType {
			x, _ := reflect.TypeAssert[Secret](a)
			y, _ := reflect.TypeAssert[Secret](b)
			if x.Set != y.Set || x.Text() != y.Text() {
				out = append(out, SettingsChange{Path: path, Secret: true})
			}
			return
		}
		if a.Kind() == reflect.Struct {
			for _, m := range members(a.Type()) {
				walk(below(path, m.name), a.FieldByIndex(m.Index), b.FieldByIndex(m.Index))
			}
			return
		}
		if reflect.DeepEqual(a.Interface(), b.Interface()) {
			return
		}
		named := a.Kind() == reflect.Slice
		if named {
			_, named = id(reflect.New(a.Type().Elem()).Elem())
		}
		if !named {
			out = append(out, SettingsChange{Path: path, Old: shown(a), New: shown(b)})
			return
		}
		moved := a.Len() == b.Len()
		for i := range a.Len() {
			own, _ := id(a.Index(i))
			at := path + "[" + own.String() + "]"
			if now := entry(b, a.Index(i)); now.IsValid() {
				walk(at, a.Index(i), now)
			} else {
				moved = false
				out = append(out, SettingsChange{Path: at, Old: shown(a.Index(i))})
			}
		}
		for i := range b.Len() {
			own, _ := id(b.Index(i))
			if !entry(a, b.Index(i)).IsValid() {
				moved = false
				out = append(out, SettingsChange{Path: path + "[" + own.String() + "]", New: shown(b.Index(i))})
			}
		}
		if before, after := ids(a), ids(b); moved && !slices.Equal(before, after) {
			out = append(out, SettingsChange{Path: path, Old: shown(reflect.ValueOf(before)), New: shown(reflect.ValueOf(after))})
		}
	}
	walk("", reflect.ValueOf(old).Elem(), reflect.ValueOf(next).Elem())
	return out
}

func ids(list reflect.Value) []string {
	out := make([]string, list.Len())
	for i := range out {
		own, _ := id(list.Index(i))
		out[i] = own.String()
	}
	return out
}

func shown(v reflect.Value) json.RawMessage {
	c := reflect.New(v.Type())
	c.Elem().Set(copied(v))
	mask(c.Elem())
	b, _ := json.Marshal(c.Interface())
	return b
}

func clone[T any](v T) T {
	out, _ := reflect.TypeAssert[T](copied(reflect.ValueOf(&v).Elem()))
	return out
}

func masked[T any](v T) T {
	c := clone(v)
	mask(reflect.ValueOf(&c).Elem())
	return c
}

// copied is v with every slice, map and pointer its own.
func copied(v reflect.Value) reflect.Value { //nolint:gocognit // one pass whose steps stand in the order they happen
	out := reflect.New(v.Type()).Elem()
	switch v.Kind() {
	case reflect.Struct:
		out.Set(v)
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				out.Field(i).Set(copied(v.Field(i)))
			}
		}
	case reflect.Slice:
		if v.IsNil() {
			return out
		}
		out.Set(reflect.MakeSlice(v.Type(), v.Len(), v.Len()))
		for i := range v.Len() {
			out.Index(i).Set(copied(v.Index(i)))
		}
	case reflect.Map:
		if v.IsNil() {
			return out
		}
		out.Set(reflect.MakeMapWithSize(v.Type(), v.Len()))
		for _, k := range v.MapKeys() {
			out.SetMapIndex(k, copied(v.MapIndex(k)))
		}
	case reflect.Pointer:
		if v.IsNil() {
			return out
		}
		out.Set(reflect.New(v.Type().Elem()))
		out.Elem().Set(copied(v.Elem()))
	default:
		out.Set(v)
	}
	return out
}

// mask takes the text out of every secret in v, which can be set.
func mask(v reflect.Value) {
	each(v, func(v reflect.Value) {
		if v.Type() == secretType {
			s, _ := reflect.TypeAssert[Secret](v)
			v.Set(reflect.ValueOf(Secret{Set: s.Set}))
		}
	})
}

// filled makes every nil list and map in *v an empty one, so an answer never
// says null for "none".
func filled(v any) {
	each(reflect.ValueOf(v).Elem(), func(v reflect.Value) {
		switch {
		case v.Kind() == reflect.Slice && v.IsNil():
			v.Set(reflect.MakeSlice(v.Type(), 0, 0))
		case v.Kind() == reflect.Map && v.IsNil():
			v.Set(reflect.MakeMap(v.Type()))
		}
	})
}

// each calls fn for v and everything in it.
func each(v reflect.Value, fn func(reflect.Value)) {
	fn(v)
	if v.Type() == secretType {
		return
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				each(v.Field(i), fn)
			}
		}
	case reflect.Slice:
		for i := range v.Len() {
			each(v.Index(i), fn)
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			e := reflect.New(v.Type().Elem()).Elem()
			e.Set(v.MapIndex(k))
			each(e, fn)
			v.SetMapIndex(k, e)
		}
	case reflect.Pointer:
		if !v.IsNil() {
			each(v.Elem(), fn)
		}
	}
}

// SettingsSection describes one section of the settings: what it is for, who may
// read and change it, and its fields.
type SettingsSection struct { //nolint:revive // the page code made from these types has all names in one space
	Name   string          `json:"name"`
	About  string          `json:"about"`
	Read   string          `json:"read"` // the permission that reads it
	Edit   string          `json:"edit"` // the permission that changes it
	Fields []SettingsField `json:"fields"`
}

// SettingsField describes one field of a section.
//
// Kind is the word of the form tag where the field has one.
type SettingsField struct { //nolint:revive // the page code made from these types has all names in one space
	Path    string          `json:"path"` // "sites[].url" for the entries of a list
	Kind    string          `json:"kind"` // text, number, switch, choice, choices, secret, list, map, object, or a finer word such as address or minutes
	Min     *int64          `json:"min,omitempty"`
	Max     *int64          `json:"max,omitempty"`
	Allowed []string        `json:"allowed,omitempty"`
	Default json.RawMessage `json:"default,omitempty"` // left out for the fields of a list's entries
	For     []string        `json:"for,omitempty"`     // for a secret: the fields beside it that say where it is sent
	Restart bool            `json:"restart,omitempty"` // a change works only after a restart
}

// Sections describes every section, in the order they were declared.
func (s *Settings) Sections() []SettingsSection {
	out := make([]SettingsSection, len(s.sections))
	for i, sec := range s.sections {
		out[i] = sec.About()
	}
	return out
}

// About describes the section.
func (s *Section[T]) About() SettingsSection {
	def := clone(s.o.Default)
	filled(&def)
	d := SettingsSection{Name: s.id, About: s.o.About, Read: s.o.Read, Edit: s.o.Edit, Fields: []SettingsField{}}
	describe(&d.Fields, "", reflect.TypeFor[T](), reflect.ValueOf(&def).Elem(), map[reflect.Type]bool{})
	return d
}

func describe(out *[]SettingsField, path string, t reflect.Type, def reflect.Value, in map[reflect.Type]bool) { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	if in[t] {
		return
	}
	in[t] = true
	defer delete(in, t)
	for _, m := range members(t) {
		f := SettingsField{Path: below(path, m.name), Restart: m.Tag.Get("restart") == "true"}
		f.Min, f.Max = bounds(m.Tag)
		var v reflect.Value
		if def.IsValid() {
			v = def.FieldByIndex(m.Index)
		}
		mt := m.Type
		if mt.Kind() == reflect.Pointer {
			mt, v = mt.Elem(), reflect.Value{}
		}
		inner, innerPath := mt, f.Path
		switch {
		case mt == secretType:
			f.Kind, f.For, inner, v = "secret", targets(m), nil, reflect.Value{}
		case mt.Implements(enumType) && mt.Kind() == reflect.String:
			f.Kind, f.Allowed = "choice", words(mt)
		case mt.Kind() == reflect.Bool:
			f.Kind = "switch"
		case mt.Kind() == reflect.String:
			f.Kind = "text"
		case mt.Kind() == reflect.Struct:
			f.Kind = "object" //nolint:goconst // a word of the output
		case mt.Kind() == reflect.Slice && mt.Elem().Implements(enumType):
			f.Kind, f.Allowed = "choices", words(mt.Elem())
		case mt.Kind() == reflect.Slice:
			f.Kind, inner, innerPath = "list", mt.Elem(), f.Path+"[]"
		case mt.Kind() == reflect.Map:
			f.Kind, inner, innerPath = "map", mt.Elem(), f.Path+"{}"
		default:
			f.Kind = "number"
		}
		if form := m.Tag.Get("form"); form != "" {
			f.Kind = form
		}
		if v.IsValid() && f.Kind != "object" {
			f.Default = shown(v)
		}
		*out = append(*out, f)
		if inner != nil && inner.Kind() == reflect.Struct {
			if f.Kind != "object" {
				v = reflect.Value{}
			}
			describe(out, innerPath, inner, v, in)
		}
	}
}

func words(t reflect.Type) []string {
	e, _ := reflect.TypeAssert[Enum](reflect.Zero(t))
	return e.Values()
}

// codec stores a section's record as JSON. A field the stored value lacks
// reads as in def, so a new field starts with its default. strict refuses a
// stored field T has no place for.
type codec[T any] struct {
	bolttable.Codec[record[T]]
	def    json.RawMessage
	strict bool
}

func newCodec[T any](def T, strict bool) codec[T] {
	filled(&def)
	b, _ := json.Marshal(def)
	return codec[T]{Codec: bolttable.JSON[record[T]](), def: b, strict: strict}
}

func (codec[T]) Format() string { return "settings" }

func (c codec[T]) Decode(b []byte, v *record[T]) error {
	var parts map[string]json.RawMessage
	if err := json.Unmarshal(b, &parts); err != nil {
		return err
	}
	whole, err := overlaid(reflect.TypeFor[T](), c.def, parts["value"])
	if err != nil {
		return err
	}
	parts["value"] = whole
	if b, err = json.Marshal(parts); err != nil {
		return err
	}
	if !c.strict {
		return json.Unmarshal(b, v)
	}
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	return d.Decode(v)
}

// overlaid is stored, a JSON value of type t, with the members it lacks taken
// from def, in structs only.
func overlaid(t reflect.Type, def, stored json.RawMessage) (json.RawMessage, error) {
	if len(stored) == 0 {
		return def, nil
	}
	if t.Kind() != reflect.Struct || t == secretType || len(def) == 0 || string(stored) == "null" {
		return stored, nil
	}
	var d, s map[string]json.RawMessage
	if err := errors.Join(json.Unmarshal(def, &d), json.Unmarshal(stored, &s)); err != nil {
		return nil, err
	}
	for _, m := range members(t) {
		v, err := overlaid(m.Type, d[m.name], s[m.name])
		if err != nil {
			return nil, err
		}
		if len(v) > 0 {
			s[m.name] = v
		}
	}
	return json.Marshal(s)
}
