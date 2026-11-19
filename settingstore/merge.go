package settingstore

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// keeper fills the section a save body replaced with what the body keeps
// from the stored document: every secret sent as null or left out that
// clear does not list, and each set-elsewhere member the body echoes.
type keeper struct {
	clear map[string]bool
	// used holds the clear paths that named a secret of the body.
	used     map[string]bool
	restored map[string]bool
	moved    []addressCheck
	fields   []fieldError
	// ambiguous is set while merging a list element whose id does not name
	// one stored element: a secret it would keep is refused.
	ambiguous bool
}

// addressCheck is a sent secret's struct in the body and in the stored
// document, and the member naming the secret's address.
type addressCheck struct {
	body, stored reflect.Value
	name         string
}

// merge fills next's section from stored, answering whether a secret the
// save sends to an address it changes was not entered with it, which asks
// for a person, and the body's field errors.
func (s *Store[D]) merge(next, stored *D, section string, cleared []string) (retarget bool, fes []fieldError) {
	k := &keeper{clear: map[string]bool{}, used: map[string]bool{}, restored: map[string]bool{}}
	for _, p := range cleared {
		k.clear[p] = true
	}
	nv, sv := reflect.ValueOf(next).Elem(), reflect.ValueOf(stored).Elem()
	s.echoed(k, nv, section)
	idx := s.shape.members[section].index
	k.value(fieldAt(nv, idx), memberAt(sv, idx), section)
	for _, p := range slices.Sorted(maps.Keys(k.clear)) {
		if !k.used[p] {
			k.refuse(p, "not_secret", "clear lists only the secrets of the saved section")
		}
	}
	s.restore(k, nv, sv)
	for _, m := range k.moved {
		if !sameMember(memberNamed(m.body, m.name), memberNamed(m.stored, m.name)) {
			retarget = true
		}
	}
	return retarget, k.fields
}

// restore sets each set-elsewhere member the body echoed to its stored
// value.
func (s *Store[D]) restore(k *keeper, next, stored reflect.Value) {
	for i, p := range s.elsewhere {
		if k.restored[p] {
			fieldAt(next, s.env[i].index).Set(cloneOrZero(memberAt(stored, s.env[i].index), s.env[i].value.Type()))
		}
	}
}

// echoed refuses each set-elsewhere member of section the body changes or
// clears, and records the ones it echoes, which keep their stored value. A
// read shows the environment's value there, so a form sends it back as it
// read it.
func (s *Store[D]) echoed(k *keeper, next reflect.Value, section string) {
	for i, p := range s.elsewhere {
		if !within(p, section) {
			continue
		}
		cleared := false
		for c := range k.clear {
			if within(c, p) {
				k.used[c], cleared = true, true
			}
		}
		if !cleared && sameEcho(memberAt(next, s.env[i].index), s.env[i].value) {
			k.restored[p] = true
		} else {
			k.refuse(p, "set_elsewhere", "set in the environment, which is where it changes")
		}
	}
}

// within reports whether path is root or lies inside it.
func within(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+".") || strings.HasPrefix(path, root+"[")
}

func (k *keeper) refuse(path, code, message string) {
	k.fields = append(k.fields, fieldError{Path: path, Code: code, Message: message})
}

// value merges b, the body's value at path, with st, the stored one (the
// zero Value when there is none), reporting whether b is now a secret that
// a save sends somewhere and the body did not enter: a kept one, or one
// the environment sets.
func (k *keeper) value(b, st reflect.Value, path string) bool {
	if k.restored[path] {
		return true
	}
	switch b.Kind() {
	case reflect.Pointer:
		return k.pointer(b, st, path)
	case reflect.Struct:
		if b.Type() == secretType {
			return k.secret(b, st, path)
		}
		k.structure(b, st, path)
	case reflect.Slice, reflect.Array:
		k.list(b, st, path)
	}
	return false
}

func (k *keeper) pointer(b, st reflect.Value, path string) bool {
	if !b.IsNil() {
		return k.value(b.Elem(), elem(st), path)
	}
	// json/v2 decodes null into a nil pointer without calling the Secret
	// unmarshaler, so a nil *Secret was sent as null or left out.
	if b.Type().Elem() != secretType {
		return false
	}
	if k.clear[path] {
		k.used[path] = true
		return false
	}
	if k.ambiguous || holdsStored(st) {
		b.Set(reflect.New(secretType))
		return k.value(b.Elem(), elem(st), path)
	}
	return false
}

// secret keeps the stored value in b unless the body entered one or clear
// lists path.
func (k *keeper) secret(b, st reflect.Value, path string) bool {
	sent, _ := reflect.TypeAssert[Secret](b)
	if k.clear[path] {
		k.used[path] = true
		if sent.state == secretEntered {
			k.refuse(path, "clear_and_set", "a secret is either cleared or entered")
		}
		return false
	}
	if sent.state == secretEntered {
		return false
	}
	stored, ok := storedSecret(st)
	switch {
	case k.ambiguous:
		k.refuse(path, "required", "a kept secret needs its element's id once in the saved list and once in the stored one; enter the value")
		return false
	case !ok || stored.state == secretUnset:
		return false
	case stored.state == secretUnreadable:
		k.refuse(path, "secret_unreadable", "the stored value no longer opens; enter it again or clear it")
		return false
	}
	b.Set(reflect.ValueOf(stored))
	return true
}

// structure merges each member of b, recording the address of each secret
// a save sends that the body did not enter.
func (k *keeper) structure(b, st reflect.Value, path string) {
	eachMemberValue(b, st, func(f *reflect.StructField, name string, bf, sf reflect.Value) {
		if !k.value(bf, sf, child(path, name)) {
			return
		}
		if a, ok := addressOf(f); ok && st.IsValid() {
			k.moved = append(k.moved, addressCheck{body: b, stored: st, name: a})
		}
	})
}

// list merges each element of b with the one stored element of the same
// id, so deleting or reordering elements never moves a secret. An element
// whose id no stored element holds keeps nothing; one whose id is sent or
// stored more than once cannot say what it keeps.
func (k *keeper) list(b, st reflect.Value, path string) {
	if !(&walker{holds: map[reflect.Type]bool{}}).holdsSecret(b.Type().Elem()) {
		return
	}
	sent, kept := idIndex(b), idIndex(st)
	for i := range b.Len() {
		at := path + "[" + strconv.Itoa(i) + "]"
		id, _ := idText(b.Index(i))
		switch {
		case len(kept[id]) == 0:
			k.value(b.Index(i), reflect.Value{}, at)
		case len(sent[id]) == 1 && len(kept[id]) == 1:
			k.value(b.Index(i), st.Index(kept[id][0]), at)
		default:
			k.ambiguous = true
			k.value(b.Index(i), reflect.Value{}, at)
			k.ambiguous = false
		}
	}
}

// idIndex maps each element id of list, a list or the zero Value, to the
// indexes holding it.
func idIndex(list reflect.Value) map[string][]int {
	ids := map[string][]int{}
	if !list.IsValid() {
		return ids
	}
	for i := range list.Len() {
		if id, ok := idText(list.Index(i)); ok {
			ids[id] = append(ids[id], i)
		}
	}
	return ids
}

// idText answers the comparison encoding of an element's id member.
func idText(e reflect.Value) (string, bool) {
	id := memberNamed(deref1(e), "id")
	if !id.IsValid() {
		return "", false
	}
	text, err := json.Marshal(id.Interface(), compareJSON)
	return string(text), err == nil
}

// eachMemberValue calls fn with each JSON member of b, a struct, and the
// same member of st, the zero Value when st or an inline pointer on the
// way is absent.
func eachMemberValue(b, st reflect.Value, fn func(f *reflect.StructField, name string, bf, sf reflect.Value)) {
	t := b.Type()
	for i := range t.NumField() {
		f := t.Field(i)
		name, inline, ok := jsonMember(&f)
		if !ok {
			continue
		}
		bf, sf := b.Field(i), fieldOf(st, i)
		if inline {
			if bf.Kind() == reflect.Pointer {
				if bf.IsNil() {
					continue
				}
				bf, sf = bf.Elem(), elem(sf)
			}
			eachMemberValue(bf, sf, fn)
			continue
		}
		fn(&f, name, bf, sf)
	}
}

// memberNamed answers v's member of JSON name, inline members included, or
// the zero Value.
func memberNamed(v reflect.Value, name string) reflect.Value {
	var found reflect.Value
	if v.Kind() != reflect.Struct {
		return found
	}
	eachMemberValue(v, reflect.Value{}, func(_ *reflect.StructField, n string, bf, _ reflect.Value) {
		if n == name && !found.IsValid() {
			found = bf
		}
	})
	return found
}

func addressOf(f *reflect.StructField) (string, bool) {
	tag, ok := f.Tag.Lookup("settings")
	if !ok {
		return "", false
	}
	return strings.CutPrefix(tag, "address=")
}

// holdsStored reports whether st is a secret holding a stored value.
func holdsStored(st reflect.Value) bool {
	stored, ok := storedSecret(deref1(st))
	return ok && stored.state != secretUnset
}

// storedSecret answers st as a Secret, false when st is the zero Value or
// another type.
func storedSecret(st reflect.Value) (Secret, bool) {
	if !st.IsValid() {
		return Secret{}, false
	}
	return reflect.TypeAssert[Secret](st)
}

// memberAt answers the member of root at index without allocating, or the
// zero Value when a nil pointer is on the way.
func memberAt(root reflect.Value, index []int) reflect.Value {
	v := root
	for _, i := range index {
		if v = deref1(v); !v.IsValid() {
			return v
		}
		v = v.Field(i)
	}
	return v
}

// deref1 follows v's pointers, answering the zero Value at a nil one.
func deref1(v reflect.Value) reflect.Value {
	for v.IsValid() && v.Kind() == reflect.Pointer {
		v = elem(v)
	}
	return v
}

func elem(v reflect.Value) reflect.Value {
	if !v.IsValid() || v.IsNil() {
		return reflect.Value{}
	}
	return v.Elem()
}

func fieldOf(v reflect.Value, i int) reflect.Value {
	if !v.IsValid() {
		return v
	}
	return v.Field(i)
}

// cloneOrZero answers a deep copy of v, or the zero value of t when v is
// the zero Value.
func cloneOrZero(v reflect.Value, t reflect.Type) reflect.Value {
	if !v.IsValid() {
		return reflect.Zero(t)
	}
	return cloneValue(v)
}

// echoJSON writes a value as a read shows it and a form sends it back: a
// secret is null unless the body entered a new plaintext.
var echoJSON = json.JoinOptions(
	json.WithMarshalers(json.MarshalToFunc(func(e *jsontext.Encoder, s Secret) error {
		if s.state == secretEntered {
			return e.WriteToken(jsontext.String("entered"))
		}
		return e.WriteToken(jsontext.Null)
	})),
	json.Deterministic(true),
)

// sameEcho reports whether body, the zero Value when absent, encodes as the
// environment's value env does in a read.
func sameEcho(body, env reflect.Value) bool {
	b := []byte("null")
	if body.IsValid() {
		var err error
		if b, err = json.Marshal(body.Interface(), echoJSON); err != nil {
			return false
		}
	}
	e, err := json.Marshal(env.Interface(), echoJSON)
	return err == nil && bytes.Equal(b, e)
}

// sameMember reports whether a and b, either the zero Value when absent,
// hold the same value.
func sameMember(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	at, aerr := json.Marshal(a.Interface(), compareJSON)
	bt, berr := json.Marshal(b.Interface(), compareJSON)
	return aerr == nil && berr == nil && bytes.Equal(at, bt)
}
