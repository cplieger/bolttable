package changefeed

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
)

// answerLayout is where an answer type carries a catch-up: the field index
// of its embedded Head, of its upserts and removed structs, and per Rows
// kind its field in each of those.
type answerLayout struct {
	kinds   map[string]kindFields
	head    int
	upserts int
	removed int
}

type kindFields struct {
	upsert  int
	removed int
}

var headType = reflect.TypeFor[Head]()

// answerFields checks that t is an answer type for f's row kinds, Rows and
// Roots, in one joined error naming each miss: a struct embedding Head
// untagged, with a struct field tagged upserts and one tagged removed and
// nothing else. The upserts struct has one field per row kind of every
// source, tagged "<kind>,omitempty", of type []W for the kind's view type W;
// removed has the same fields of type []string.
func (f *Feed) answerFields(t reflect.Type) (answerLayout, error) {
	l := answerLayout{kinds: map[string]kindFields{}, head: -1, upserts: -1, removed: -1}
	if t.Kind() != reflect.Struct {
		return l, fmt.Errorf("changefeed: answer type %s is not a struct", t)
	}
	var errs []error
	for i := range t.NumField() {
		errs = append(errs, l.place(t, i))
	}
	if l.head < 0 {
		errs = append(errs, fmt.Errorf("changefeed: answer type %s embeds no changefeed.Head", t))
	}
	views := f.answerKinds()
	if l.upserts >= 0 {
		errs = append(errs, l.kindsOf(t, t.Field(l.upserts).Type, "upserts", views, true)...)
	} else {
		errs = append(errs, fmt.Errorf("changefeed: answer type %s has no field tagged upserts", t))
	}
	if l.removed >= 0 {
		errs = append(errs, l.kindsOf(t, t.Field(l.removed).Type, "removed", views, false)...)
	} else {
		errs = append(errs, fmt.Errorf("changefeed: answer type %s has no field tagged removed", t))
	}
	return l, errors.Join(errs...)
}

// place records t's field i as the Head, upserts or removed field.
func (l *answerLayout) place(t reflect.Type, i int) error {
	field := t.Field(i)
	tag := field.Tag.Get("json")
	if field.Anonymous && field.Type == headType && tag == "" {
		l.head = i
		return nil
	}
	at := map[string]*int{"upserts": &l.upserts, "removed": &l.removed}[tag]
	switch {
	case !field.IsExported() || at == nil:
		return fmt.Errorf("changefeed: answer type %s field %s is not the embedded Head, upserts or removed", t, field.Name)
	case field.Type.Kind() != reflect.Struct:
		return fmt.Errorf("changefeed: answer type %s field %s tagged %s is %s, want a struct", t, field.Name, tag, field.Type)
	case *at >= 0:
		return fmt.Errorf("changefeed: answer type %s field %s tags %s twice", t, field.Name, tag)
	}
	*at = i
	return nil
}

// kindsOf checks the upserts or removed struct st has exactly one field per
// row kind in views, recording each field's index.
func (l *answerLayout) kindsOf(t, st reflect.Type, part string, views answerKinds, upserts bool) []error {
	var errs []error
	seen := map[string]bool{}
	for i := range st.NumField() {
		field := st.Field(i)
		name, err := kindField(&field, views, upserts)
		if err != nil {
			errs = append(errs, fmt.Errorf("changefeed: answer type %s %s field %s: %w", t, part, field.Name, err))
			continue
		}
		if seen[name] {
			errs = append(errs, fmt.Errorf("changefeed: answer type %s %s names kind %q twice", t, part, name))
			continue
		}
		seen[name] = true
		at := l.kinds[name]
		if upserts {
			at.upsert = i
		} else {
			at.removed = i
		}
		l.kinds[name] = at
	}
	for _, name := range slices.Sorted(maps.Keys(views.rows)) {
		if !seen[name] {
			errs = append(errs, fmt.Errorf("changefeed: answer type %s %s has no field for row kind %q", t, part, name))
		}
	}
	return errs
}

// kindField is the row kind field names, or why it is no row kind field:
// an upserts field is []W of the kind's view type W, a removed one []string.
func kindField(field *reflect.StructField, views answerKinds, upserts bool) (string, error) {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	view, rows := views.rows[name]
	switch {
	case !field.IsExported() || field.Anonymous:
		return "", errors.New("not an exported, named field")
	case views.signals[name]:
		return "", fmt.Errorf("kind %q is a Signal kind, which has no rows", name)
	case !rows:
		return "", fmt.Errorf("json name %q names no Rows or Roots kind", name)
	case field.Tag.Get("json") != name+",omitempty":
		return "", fmt.Errorf("json tag %q, want %q", field.Tag.Get("json"), name+",omitempty")
	}
	want := reflect.TypeFor[[]string]()
	if upserts {
		want = reflect.SliceOf(view)
	}
	if field.Type != want {
		return "", fmt.Errorf("type %s, want %s", field.Type, want)
	}
	return name, nil
}

// answerKinds is each row kind of every logged source by name, with its
// view type, and each Signal kind.
type answerKinds struct {
	rows    map[string]reflect.Type
	signals map[string]bool
}

func (f *Feed) answerKinds() answerKinds {
	ks := answerKinds{rows: map[string]reflect.Type{}, signals: map[string]bool{}}
	for _, s := range f.sources {
		for _, k := range s.kinds {
			if k.rows != nil {
				ks.rows[k.name] = k.rows.view
			} else {
				ks.signals[k.name] = true
			}
		}
	}
	return ks
}

// answerShape fills answer type A, checked against a feed's row kinds.
type answerShape[A any] struct {
	layout answerLayout
}

// newAnswerShape checks A against f's row kinds; see answerFields.
func newAnswerShape[A any](f *Feed) (*answerShape[A], error) {
	l, err := f.answerFields(reflect.TypeFor[A]())
	if err != nil {
		return nil, err
	}
	return &answerShape[A]{layout: l}, nil
}

// fill answers a as an A. a comes from the feed s was checked against, so
// every kind it names has its fields.
func (s *answerShape[A]) fill(a *catchUpAnswer) A {
	var out A
	v := reflect.ValueOf(&out).Elem()
	v.Field(s.layout.head).Set(reflect.ValueOf(Head{Source: a.source, Epoch: a.epoch, Rev: a.rev, Full: a.full, Signals: a.signals}))
	upserts, removed := v.Field(s.layout.upserts), v.Field(s.layout.removed)
	for name, rows := range a.upserts {
		field := upserts.Field(s.layout.kinds[name].upsert)
		list := reflect.MakeSlice(field.Type(), 0, len(rows))
		for _, r := range rows {
			rv := reflect.ValueOf(r)
			if !rv.IsValid() {
				rv = reflect.Zero(field.Type().Elem())
			}
			list = reflect.Append(list, rv)
		}
		field.Set(list)
	}
	for name, keys := range a.removed {
		removed.Field(s.layout.kinds[name].removed).Set(reflect.ValueOf(keys))
	}
	return out
}
