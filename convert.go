package bolttable

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"go.etcd.io/bbolt"
)

// ErrDrop is a step's answer for a record that is to leave the store with
// the update.
var ErrDrop = errors.New("bolttable: the step drops this record")

// formStep is one declared step of a table: how a record of one form becomes
// one of the next.
type formStep struct {
	from                 int
	inK, inV, outK, outV reflect.Type
	parse                func([]byte) (any, error)
	decode               func([]byte) (any, error)
	convert              func(k, v any) (nk, nv any, err error)
}

// DefineStep declares how a record t stored in form from becomes one of
// form from+1. k and v are the codecs of the old form; they stay in the app
// for as long as a file of that form may turn up. An old file runs through
// every step from its form to TableOptions.Form in one open. fn answers the
// record's new key and value, or ErrDrop for a record that is to go; any
// other error refuses the update and leaves the file as it was. A stored
// JSON member the old value type does not have refuses it too, so nothing is
// lost unseen.
func DefineStep[K1, V1, K2, V2 any](t TableRef, from int, k KeyCodec[K1], v Codec[V1],
	fn func(k K1, v *V1) (K2, *V2, error),
) error {
	var d *tableDef
	if t != nil {
		d = t.table()
	}
	if d == nil {
		return fmt.Errorf("%w: a step of a nil table", ErrMisuse)
	}
	s := d.ns.schema
	if err := s.refuse(nil); err != nil {
		return err
	}
	r := checkKeyCodec(k)
	if r == "" {
		r = checkValueCodec(v)
	}
	switch {
	case r != "":
	case s.sealed.Load():
		r = errSealed
	case fn == nil:
		r = "the function is nil"
	case from < 1 || from >= d.form:
		r = fmt.Sprintf("the table's form is %d", d.form)
	case d.stepFrom(from) != nil:
		r = "the form has a step already"
	}
	if r != "" {
		return s.refuse(fmt.Errorf("%w: the step of table %q from form %d: %s", ErrMisuse, d.id, from, r))
	}
	_, isJSON := any(v).(jsonCodec[V1])
	d.steps = append(d.steps, &formStep{
		from: from,
		inK:  reflect.TypeFor[K1](), inV: reflect.TypeFor[V1](), outK: reflect.TypeFor[K2](), outV: reflect.TypeFor[V2](),
		parse: func(b []byte) (any, error) { return k.ParseKey(b) },
		decode: func(b []byte) (any, error) {
			val := new(V1)
			if isJSON {
				if err := decodeWhole(b, val); err != nil {
					return nil, err
				}
				return val, nil
			}
			return val, v.Decode(b, val)
		},
		convert: func(k, v any) (any, any, error) {
			kk, _ := k.(K1)
			vv, _ := v.(*V1)
			nk, nv, err := fn(kk, vv)
			if err == nil && nv == nil {
				err = errors.New("bolttable: the step answers no record; ErrDrop drops one")
			}
			return nk, nv, err
		},
	})
	return nil
}

// DefineMerge declares how two records of t that steps bring to one key
// become one. Without it such an update is refused. fn may be called with
// the result of an earlier call; the order is the byte order of the stored
// values, so a repeated update answers the same.
func DefineMerge[K, V any](t *Table[K, V], fn func(k K, a, b *V) (*V, error)) error {
	d := t.table()
	if d == nil {
		return fmt.Errorf("%w: a merge of a nil table", ErrMisuse)
	}
	s := d.ns.schema
	if err := s.refuse(nil); err != nil {
		return err
	}
	r := ""
	switch {
	case s.sealed.Load():
		r = errSealed
	case fn == nil:
		r = "the function is nil"
	case d.merge != nil:
		r = "the table has a merge already"
	}
	if r != "" {
		return s.refuse(fmt.Errorf("%w: the merge of table %q: %s", ErrMisuse, d.id, r))
	}
	d.merge = func(k, a, b any) (any, error) {
		kk, _ := k.(K)
		va, _ := a.(*V)
		vb, _ := b.(*V)
		v, err := fn(kk, va, vb)
		if err == nil && v == nil {
			err = errors.New("bolttable: the merge answers no record")
		}
		return v, err
	}
	return nil
}

func (d *tableDef) stepFrom(form int) *formStep {
	i := slices.IndexFunc(d.steps, func(s *formStep) bool { return s.from == form })
	if i < 0 {
		return nil
	}
	return d.steps[i]
}

// chain answers the steps from form to d's form, or the form that has none.
func (d *tableDef) chain(form int) (steps []*formStep, missing int) {
	for ; form < d.form; form++ {
		s := d.stepFrom(form)
		if s == nil {
			return nil, form
		}
		steps = append(steps, s)
	}
	return steps, 0
}

// stepRefusals names each step whose result the next one, or the table,
// does not take.
func (d *tableDef) stepRefusals() []string {
	var out []string
	for _, s := range d.steps {
		k, v := d.keyType, d.valueType
		if s.from+1 < d.form {
			next := d.stepFrom(s.from + 1)
			if next == nil {
				out = append(out, fmt.Sprintf("table %q: form %d has a step and form %d has none", d.id, s.from, s.from+1))
				continue
			}
			k, v = next.inK, next.inV
		}
		if s.outK != k || s.outV != v {
			out = append(out, fmt.Sprintf("table %q: the step from form %d answers %v and %v, form %d has %v and %v", d.id, s.from, s.outK, s.outV, s.from+1, k, v))
		}
	}
	return out
}

// decodeWhole decodes b into v and refuses a member v has no place for.
func decodeWhole(b []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("bolttable: data after the JSON value")
	}
	return nil
}

// converted runs one stored record through steps and answers it encoded in
// d's form; ok is false for a record a step drops.
func (d *tableDef) converted(steps []*formStep, key, value []byte) (nk, nv []byte, ok bool, err error) {
	value, err = d.unseal(key, value)
	if err != nil {
		return nil, nil, false, err
	}
	k, err := steps[0].parse(bytes.Clone(key))
	if err != nil {
		return nil, nil, false, errUnfit
	}
	v, err := steps[0].decode(bytes.Clone(value))
	if err != nil {
		return nil, nil, false, unfit(err)
	}
	for _, s := range steps {
		if pe := catch(func() { k, v, err = s.convert(k, v) }); pe != nil {
			err = pe
		}
		if errors.Is(err, ErrDrop) {
			return nil, nil, false, nil
		}
		if err != nil {
			return nil, nil, false, fmt.Errorf("the step from form %d: %w", s.from, err)
		}
	}
	nk = d.appendKey(k)
	if len(nk) == 0 || len(nk) > bbolt.MaxKeySize {
		return nil, nil, false, fmt.Errorf("%w: a converted key of %d bytes", ErrTooLarge, len(nk))
	}
	if nv, err = d.encodeChecked(v); err != nil {
		return nil, nil, false, err
	}
	return nk, d.seal(nk, nv), true, nil
}

var (
	errDamaged = errors.New("bolttable: the stored record is damaged")
	errUnfit   = errors.New("a stored field has no place in it, or another kind")
)

// unfit is errUnfit with the field's name, where encoding/json tells it: its
// own text can hold a stored value.
func unfit(err error) error {
	if te, ok := errors.AsType[*json.UnmarshalTypeError](err); ok && te.Field != "" {
		return fmt.Errorf("%w (%s)", errUnfit, te.Field)
	}
	if _, rest, ok := strings.Cut(err.Error(), "unknown field "); ok {
		return fmt.Errorf("%w (%s)", errUnfit, rest)
	}
	return errUnfit
}

// encodeChecked encodes v, a *V, under d's value limit.
func (d *tableDef) encodeChecked(v any) ([]byte, error) {
	b, err := d.encode(v)
	if err != nil {
		return nil, fmt.Errorf("%w: value codec %q: %w", ErrMisuse, d.valueFormat, err)
	}
	if len(b) > d.maxValue {
		return nil, fmt.Errorf("%w: a value of %d bytes, over MaxValue %d", ErrTooLarge, len(b), d.maxValue)
	}
	return bytes.Clone(b), nil
}

func (d *tableDef) mergeValues(key, a, b []byte) ([]byte, error) {
	k, err := d.parse(bytes.Clone(key))
	if err != nil {
		return nil, err
	}
	va, err := d.value(key, a, false)
	if err != nil {
		return nil, err
	}
	vb, err := d.value(key, b, false)
	if err != nil {
		return nil, err
	}
	var m any
	if pe := catch(func() { m, err = d.merge(k, va, vb) }); pe != nil {
		err = pe
	}
	if err != nil {
		return nil, fmt.Errorf("%w: the merge of table %s: %w", ErrUpgradeBlocked, d.qualified(), err)
	}
	v, err := d.encodeChecked(m)
	if err != nil {
		return nil, err
	}
	return d.seal(key, v), nil
}

// highestKey answers the larger of seq and key read as a number, for a
// table whose keys are numbers.
func (d *tableDef) highestKey(seq uint64, key []byte) uint64 {
	if !d.intKey() || len(key) != 8 {
		return seq
	}
	return max(seq, binary.BigEndian.Uint64(key))
}
