package bolttable

import (
	"cmp"
	"fmt"
	"reflect"
	"strings"

	"go.etcd.io/bbolt"
)

// TableOptions configures a table.
type TableOptions struct {
	// ID is the table's declaration ID, starting with its namespace ID's
	// first segment and a dot. It never changes; the name may.
	ID string
	// ClearGroup, a declaration ID, names tables always cleared together,
	// which may sit in two namespaces, each clearable. Empty means the
	// table is its own group.
	ClearGroup string
	// Form is the number of the form this build stores the table's records
	// in: 1 when zero, and one more whenever a stored record has to change.
	// DefineStep says how; a clearable table without a step is emptied.
	Form int
	// Silent tables record no change-feed subjects.
	Silent bool
	// Sealed declares that the values hold values sealed with sealed;
	// stored beside Silent, outside every digest. The library cannot read
	// a codec's bytes, so every table holding a sealed value declares it.
	Sealed bool
	// MaxValue is the largest encoded value Put accepts, framing included,
	// in bytes. Zero means 16 MiB. A value below zero or above the engine's
	// value limit (2^31 - 2 bytes) answers ErrMisuse at DefineTable.
	MaxValue int
}

// defaultMaxValue is the MaxValue of a table that declares none.
const defaultMaxValue = 16 << 20

// Table is a declared table whose keys are K and values V.
type Table[K, V any] struct{ def *tableDef }

// TableRef is any declared table: *Table[K, V] implements it. Calls that
// take tables of several types (Tx.Clear, TableGeneration) take it.
type TableRef interface {
	table() *tableDef
}

func (t *Table[K, V]) table() *tableDef {
	if t == nil {
		return nil
	}
	return t.def
}

// tableDef is a table's declaration, shared by every open of its schema.
type tableDef struct {
	ns            *Namespace
	id            string
	name          string
	clearGroup    string
	keyFormat     string
	keyRevision   string // as the codec reports it
	valueFormat   string
	valueRevision string                    // as the codec reports it
	keyCodec      any                       // the KeyCodec[K]
	valueCodec    any                       // the Codec[V]
	parse         func([]byte) (any, error) // the key codec's ParseKey, as K
	decode        func([]byte) (any, error) // the value codec's Decode into a fresh V, as *V
	encode        func(any) ([]byte, error) // the value codec's Append of a *V
	appendKey     func(any) []byte          // the key codec's AppendKey of a K
	indexes       []*indexDef
	counters      []*counterDef
	cascades      []*cascadeDef // the cascades whose parent this table is
	removals      []Removal
	dropped       []Dropped              // the value codec's, every revision
	built         map[string]builtMember // the JSON codec's members by path; nil for an app codec
	desc          Descriptor
	maxValue      int
	form          int // TableOptions.Form, 1 or more
	steps         []*formStep
	merge         func(k, a, b any) (any, error) // DefineMerge's, nil for none
	keyType       reflect.Type
	valueType     reflect.Type
	keyPath       keyPath
	prefix        byte
	silent        bool
	sealed        bool
	copyValue     bool // the value codec is an app's: encoding copies its result
	blobs         bool // the value codec is Blobs': every derived structure reads the header alone
}

func (d *tableDef) info() TableInfo {
	return TableInfo{
		ID: d.id, Name: d.name, Namespace: d.ns.id, ClearGroup: d.clearGroup, Prefix: d.prefix,
		Silent: d.silent, Clearable: d.ns.clearable, Sealed: d.sealed,
	}
}

// DefineTable declares a table in ns. prefix is the table's subject byte
// in the change feed, unique in the schema and fixed for the table's life;
// name follows the ID character rules, is unique in ns and may change
// between builds with no data step. It answers ErrMisuse, naming the table
// and the rule, for a declaration outside the ID rules, a nil codec, or a
// codec outside its Format and Revision rules. A codec is the library's
// only when its dynamic type is one of the library's codec types, so a
// type embedding one is an app codec.
func DefineTable[K, V any](ns *Namespace, prefix byte, name string,
	k KeyCodec[K], v Codec[V], o TableOptions,
) (*Table[K, V], error) {
	if ns == nil || ns.schema == nil {
		return nil, fmt.Errorf("%w: table %q (ID %q): the namespace is nil or was not made by Schema.Namespace", ErrMisuse, name, o.ID)
	}
	s := ns.schema
	if err := s.refuse(nil); err != nil {
		return nil, err
	}
	if r := ns.checkTable(prefix, name, o.ID); r != "" {
		return nil, s.refuse(fmt.Errorf("%w: table %q (ID %q) of namespace %q: %s", ErrMisuse, name, o.ID, ns.id, r))
	}
	r := checkKeyCodec(k)
	if r == "" {
		r = checkValueCodec(v)
	}
	if r == "" && (o.MaxValue < 0 || o.MaxValue > bbolt.MaxValueSize) {
		r = fmt.Sprintf("MaxValue %d is outside 0 to %d bytes", o.MaxValue, bbolt.MaxValueSize)
	}
	if r == "" && o.Form < 0 {
		r = fmt.Sprintf("Form %d is below zero", o.Form)
	}
	if r != "" {
		return nil, s.refuse(fmt.Errorf("%w: table %q (ID %q) of namespace %q: %s", ErrMisuse, name, o.ID, ns.id, r))
	}
	_, blobs := any(v).(blobCodec)
	d := &tableDef{
		ns: ns, id: o.ID, name: name, clearGroup: o.ClearGroup, prefix: prefix, silent: o.Silent, sealed: o.Sealed,
		keyFormat: k.Format(), keyRevision: k.Revision(), valueFormat: v.Format(), valueRevision: v.Revision(), desc: v.Schema(),
		keyCodec: k, valueCodec: v, keyPath: keyPathOf(k), copyValue: !libraryValueCodec(v), blobs: blobs, maxValue: cmp.Or(o.MaxValue, defaultMaxValue),
		form: cmp.Or(o.Form, 1), keyType: reflect.TypeFor[K](), valueType: reflect.TypeFor[V](),
		parse:     func(b []byte) (any, error) { return k.ParseKey(b) },
		appendKey: func(key any) []byte { kk, _ := key.(K); return k.AppendKey(nil, kk) },
		decode: func(b []byte) (any, error) {
			if blobs && payloadReadHook != nil {
				payloadReadHook(qualified(ns.name, name), len(b))
			}
			val := new(V)
			return val, v.Decode(b, val)
		},
		encode: func(val any) ([]byte, error) { vv, _ := val.(*V); return v.Append(nil, vv) },
	}
	if c, ok := any(v).(jsonCodec[V]); ok {
		d.dropped, d.built = c.dropped, c.built
	}
	s.tables = append(s.tables, d)
	s.ids[d.id] = fmt.Sprintf("table %q of namespace %q", name, ns.id)
	s.prefixes[prefix] = d
	ns.tableNames[name] = true
	return &Table[K, V]{def: d}, nil
}

func (ns *Namespace) checkTable(prefix byte, name, id string) string {
	s := ns.schema
	switch {
	case s.sealed.Load():
		return errSealed
	case !validID(name):
		return "a name " + idChars
	case ns.tableNames[name]:
		return "the name is taken by another table of the namespace"
	}
	if r := checkID(id); r != "" {
		return r
	}
	if first, _, _ := strings.Cut(ns.id, "."); !strings.HasPrefix(id, first+".") {
		return fmt.Sprintf("a table ID starts with its namespace ID's first segment and a dot (%q)", first+".")
	}
	if r := s.idTaken(id); r != "" {
		return r
	}
	if d, ok := s.prefixes[prefix]; ok {
		return fmt.Sprintf("prefix 0x%02x is taken by table %q (ID %q)", prefix, d.name, d.id)
	}
	return ""
}
