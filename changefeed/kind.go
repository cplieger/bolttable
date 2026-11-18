package changefeed

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"

	"github.com/cplieger/bolttable"
)

// Kind is one name the feed announces, built by Rows or Signal. It claims
// table prefixes, marks and synthetic subject prefixes of its source; a
// commit touching any of them touches the kind.
type Kind struct {
	spec *kindSpec
}

// kindSpec is a Kind's claims. A Kind's methods copy it before a change, so
// a Kind value never changes once built.
type kindSpec struct {
	rows *rowsKind
	name string
	// fault is why a constructor could not build the kind; the feed's
	// constructor reports it with every other refusal.
	fault     string
	tables    []byte
	marks     []string
	synthetic [][]byte
}

// rowsKind is what a Rows kind's catch-up reads: read answers the row a
// subject names, projected, or found false when the row is gone.
type rowsKind struct {
	view reflect.Type
	read func(r *bolttable.ReadTx, s bolttable.Subject) (key string, row any, found bool, err error)
}

// Rows returns a kind whose catch-up answers each changed row of t through
// view, and each removed row's key. A Rows kind's projected rows go whole to
// every principal of every view that holds the kind, and view takes no
// principal. So use Rows only when every principal of every shape that admits
// the kind may receive every projected row; otherwise split the table by
// shape (one kind each), and read rows that differ per principal within one
// shape through a Personal row, which names no kind outside a OnePerson table.
func Rows[K, V, W any](name string, t *bolttable.Table[K, V], key func(K) string, view func(K, *V) W) Kind {
	k := &kindSpec{name: name}
	if t == nil || key == nil || view == nil {
		k.fault = "Rows needs a table, a key function and a view function"
		return Kind{spec: k}
	}
	k.tables = []byte{t.Prefix()}
	k.rows = &rowsKind{
		view: reflect.TypeFor[W](),
		read: func(r *bolttable.ReadTx, s bolttable.Subject) (string, any, bool, error) {
			id, err := t.Key(s)
			if err != nil {
				return "", nil, false, err
			}
			v, found, err := t.Get(r, id)
			if err != nil || !found {
				return key(id), nil, false, err
			}
			return key(id), view(id, &v), true, nil
		},
	}
	return Kind{spec: k}
}

// Signal returns a kind with no row on the wire: a commit touching one of
// tables, or a mark or synthetic subject the kind claims, lists it in a
// catch-up's signals, and the reader re-reads its own row.
func Signal(name string, tables ...Prefixed) Kind {
	k := &kindSpec{name: name}
	for i, t := range tables {
		if isNil(t) {
			k.fault = fmt.Sprintf("table %d of Signal is nil", i)
			continue
		}
		k.tables = append(k.tables, t.Prefix())
	}
	return Kind{spec: k}
}

// WithMarks returns k also claiming every commit that carries one of marks.
func (k Kind) WithMarks(marks ...string) Kind {
	c := k.clone()
	c.marks = append(c.marks, marks...)
	return Kind{spec: c}
}

// WithSynthetic returns k also claiming every Synthetic subject whose key
// starts with one of prefixes.
func (k Kind) WithSynthetic(prefixes ...[]byte) Kind {
	c := k.clone()
	for _, p := range prefixes {
		c.synthetic = append(c.synthetic, bytes.Clone(p))
	}
	return Kind{spec: c}
}

// clone copies k's claims; the zero Kind clones to an empty, unnamed one.
func (k Kind) clone() *kindSpec {
	if k.spec == nil {
		return &kindSpec{}
	}
	c := *k.spec
	c.tables = slices.Clone(c.tables)
	c.marks = slices.Clone(c.marks)
	c.synthetic = slices.Clone(c.synthetic)
	return &c
}

// claims answers k's claims; the zero Kind has none and no name.
func (k Kind) claims() *kindSpec {
	if k.spec == nil {
		return &kindSpec{}
	}
	return k.spec
}

// Prefixed is a table a Signal kind claims; bolttable's *Table is one.
type Prefixed interface{ Prefix() byte }

// isNil reports a nil Prefixed, including a typed nil pointer, whose Prefix
// would panic.
func isNil(p Prefixed) bool {
	if p == nil {
		return true
	}
	v := reflect.ValueOf(p)
	return v.Kind() == reflect.Pointer && v.IsNil()
}

// Source is one logged source: a bolttable DB with its own epoch and change
// log, and the kinds that claim its tables.
type Source struct {
	Name   string            // a lowercase letter, then at most 31 lowercase letters, digits or underscores
	Schema *bolttable.Schema // every non-silent table of it needs a kind
	Kinds  []Kind
}
