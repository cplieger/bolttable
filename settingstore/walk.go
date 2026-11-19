package settingstore

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

var secretType = reflect.TypeFor[Secret]()

// shape is what the walk of a document type found: every member reachable
// through structs alone, by dotted JSON path, and the type's refusals.
type shape struct {
	members   map[string]member
	top       []string
	refusals  []string
	fields    int
	hasSecret bool
}

// member is one struct member of the document type. index is its field
// index chain from the document struct, inline fields included.
type member struct {
	typ     reflect.Type
	address string
	index   []int
}

// walkType walks t, the document type, following json/v2's member rules: a
// json:"-" field and an unexported field are skipped, an embedded struct
// with no JSON name and an inline field are members of their parent.
func walkType(t reflect.Type) *shape {
	s := &shape{members: map[string]member{}}
	if t.Kind() != reflect.Struct {
		s.refusals = append(s.refusals, fmt.Sprintf("the document type %s is not a struct", t))
		return s
	}
	w := walker{shape: s, stack: map[reflect.Type]bool{}, holds: map[reflect.Type]bool{}}
	w.structMembers(t, "", nil, true, false)
	return s
}

type walker struct {
	*shape
	stack map[reflect.Type]bool
	holds map[reflect.Type]bool
}

// structMembers walks t's members at path. index is t's own index chain,
// nil under a list or a map, where no member is recorded.
func (w *walker) structMembers(t reflect.Type, path string, index []int, top, listed bool) {
	if w.stack[t] {
		return
	}
	w.stack[t] = true
	defer delete(w.stack, t)
	names := map[string]bool{}
	var addressed [][2]string
	w.eachMember(t, index, func(f reflect.StructField, name string, idx []int) {
		p := child(path, name)
		names[name] = true
		w.fields++
		if top {
			w.top = append(w.top, name)
		}
		m := member{typ: f.Type, index: idx}
		if a, ok := w.settingsTag(&f, p); ok {
			addressed = append(addressed, [2]string{p, a})
			m.address = child(path, a)
		}
		if deref(f.Type) == secretType {
			w.hasSecret = true
		}
		if !listed {
			w.members[p] = m
		}
		w.value(f.Type, p, idx, listed)
	})
	for _, a := range addressed {
		if !names[a[1]] {
			w.refusals = append(w.refusals, fmt.Sprintf("the address %q of the secret at %s names no member beside it", a[1], a[0]))
		}
	}
}

// eachMember calls fn with every JSON member of t, descending into inline
// fields.
func (w *walker) eachMember(t reflect.Type, index []int, fn func(f reflect.StructField, name string, idx []int)) {
	for i := range t.NumField() {
		f := t.Field(i)
		name, inline, ok := jsonMember(&f)
		if !ok {
			continue
		}
		var idx []int
		if index != nil {
			idx = append(slices.Clone(index), i)
		}
		if inline {
			// reflect refuses the address of a value reached through an
			// unexported field, which eachSecret needs.
			if !f.IsExported() && w.shape != nil && w.holdsSecret(f.Type) {
				w.refusals = append(w.refusals, fmt.Sprintf("a secret is reachable through the unexported embedded %s", f.Type))
				continue
			}
			w.eachMember(deref(f.Type), idx, fn)
			continue
		}
		fn(f, name, idx)
	}
}

// settingsTag reads f's settings tag, answering a secret's address.
func (w *walker) settingsTag(f *reflect.StructField, path string) (string, bool) {
	tag, ok := f.Tag.Lookup("settings")
	if !ok {
		return "", false
	}
	a, ok := strings.CutPrefix(tag, "address=")
	switch {
	case deref(f.Type) != secretType:
		w.refusals = append(w.refusals, fmt.Sprintf("the settings tag of %s is on a member that is not a Secret", path))
	case !ok || a == "":
		w.refusals = append(w.refusals, fmt.Sprintf("the settings tag %q of %s is not address=<member>", tag, path))
	default:
		return a, true
	}
	return "", false
}

// value walks a member's type below path.
func (w *walker) value(t reflect.Type, path string, index []int, listed bool) {
	t = deref(t)
	switch t.Kind() {
	case reflect.Struct:
		if t != secretType {
			w.structMembers(t, path, index, false, listed)
		}
	case reflect.Slice, reflect.Array:
		e := t.Elem()
		if w.holdsSecret(e) && !hasID(e) {
			w.refusals = append(w.refusals, fmt.Sprintf("the list at %s holds a secret, so its element needs an id member", path))
		}
		w.value(e, path+"[]", nil, true)
	case reflect.Map:
		if w.holdsSecret(t.Elem()) {
			w.refusals = append(w.refusals, fmt.Sprintf("a secret at %s is reachable through a map", path))
		}
		w.value(t.Elem(), path+"[]", nil, true)
	}
}

// holdsSecret reports whether a value of t can hold a Secret.
func (w *walker) holdsSecret(t reflect.Type) bool {
	t = deref(t)
	if t == secretType {
		return true
	}
	if held, seen := w.holds[t]; seen {
		return held
	}
	w.holds[t] = false
	held := false
	switch t.Kind() {
	case reflect.Struct:
		w.eachMember(t, nil, func(f reflect.StructField, _ string, _ []int) {
			held = held || w.holdsSecret(f.Type)
		})
	case reflect.Slice, reflect.Array, reflect.Map:
		held = w.holdsSecret(t.Elem())
	}
	w.holds[t] = held
	return held
}

// hasID reports whether a list element of type t is a struct with an id
// member, which matches a kept secret to its element.
func hasID(t reflect.Type) bool {
	t = deref(t)
	if t.Kind() != reflect.Struct {
		return false
	}
	found := false
	(&walker{}).eachMember(t, nil, func(_ reflect.StructField, name string, _ []int) {
		found = found || name == "id"
	})
	return found
}

// jsonMember answers f's JSON member name, or inline when its members are
// its parent's, as json/v2 reads the field.
func jsonMember(f *reflect.StructField) (name string, inline, ok bool) {
	tag := f.Tag.Get("json")
	if tag == "-" {
		return "", false, false
	}
	name, opts, _ := strings.Cut(tag, ",")
	if f.Anonymous && name == "" && deref(f.Type).Kind() == reflect.Struct && deref(f.Type) != secretType {
		return "", true, true
	}
	if !f.IsExported() {
		return "", false, false
	}
	if slices.Contains(strings.Split(opts, ","), "inline") {
		return "", true, true
	}
	if name == "" {
		name = f.Name
	}
	return name, false, true
}

func deref(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}

func child(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

// eachSecret calls fn with every Secret in v, an addressable document value
// at path, and its path: a member as parent.name, a list element as
// parent[i].
func eachSecret(v reflect.Value, path string, fn func(path string, s *Secret)) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			eachSecret(v.Elem(), path, fn)
		}
	case reflect.Struct:
		if v.Type() == secretType {
			s, _ := reflect.TypeAssert[*Secret](v.Addr())
			fn(path, s)
			return
		}
		eachField(v, path, fn)
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			eachSecret(v.Index(i), path+"["+strconv.Itoa(i)+"]", fn)
		}
	}
}

func eachField(v reflect.Value, path string, fn func(path string, s *Secret)) {
	t := v.Type()
	for i := range t.NumField() {
		f := t.Field(i)
		name, inline, ok := jsonMember(&f)
		if !ok {
			continue
		}
		if inline {
			fv := v.Field(i)
			if fv.Kind() == reflect.Pointer {
				if fv.IsNil() {
					continue
				}
				fv = fv.Elem()
			}
			eachField(fv, path, fn)
			continue
		}
		eachSecret(v.Field(i), child(path, name), fn)
	}
}
