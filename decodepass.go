package bolttable

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math/big"
	"reflect"
	"slices"
	"strings"

	"go.etcd.io/bbolt"
)

// passRowHook, when set, is called for every row the decode pass reads.
var passRowHook func()

// maxFindingKeys bounds the row fingerprints a decode-pass finding names.
const maxFindingKeys = 8

// The decode-pass finding kinds, as a finding's declaration ends.
const (
	passNotKept = "not kept"
	passLossy   = "lossy"
)

// decodePass runs the round trip over every row of d, whose stored
// descriptor's members are stored, in key order: a finding refuses the
// open, or is the clear on a table clearable on both sides. Damaged rows
// are skipped; a missing rows bucket answers its *CorruptError.
func (c *comparison) decodePass(d *tableDef, st storedTable, stored []member) error {
	var rows *bbolt.Bucket
	if tb := tableBucket(c.tx, d); tb != nil {
		rows = tb.Bucket(rowsBucket)
	}
	if rows == nil {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
	}
	p := newPassTable(stored, d.built)
	p.decode, p.encode, p.fp = d.decode, d.encode, c.key.of
	p.ns, p.table = d.ns.id, d.id
	for _, dr := range slices.Concat(d.dropped, storedDrops(st.entry)) {
		if dr.Revision == d.valueRevision && dr.Path.segs != "" {
			p.exempt = append(p.exempt, dr.Path)
		}
	}
	found, damaged := p.rows(rows)
	if damaged.Count > 0 {
		damaged.Namespace, damaged.Table = d.ns.id, d.id
		c.damaged = append(c.damaged, damaged)
	}
	if len(found) > 0 {
		c.trigger(d, st.m, found...)
	}
	return nil
}

// storedDrops answers the member reservations e records.
func storedDrops(e *tableEntry) []Dropped {
	var out []Dropped
	for _, rec := range e.reservations {
		r := byteReader{b: rec}
		if r.byte1() == recordDrop {
			out = append(out, Dropped{Path: Path{segs: string(r.bytes())}, Revision: r.str()})
		}
	}
	return out
}

// passTable is what the round trip reads of one table.
type passTable struct {
	types         map[string]builtMember // the build's members by path
	decode        func([]byte) (any, error)
	encode        func(any) ([]byte, error)
	fp            func([]byte) string // fingerprints a row key
	stored, built descTree
	ns, table     string // the table's namespace and table IDs
	exempt        []Path // the stored paths a discard is authorised at or below
}

// rows runs the round trip over every row of rows in key order and
// answers a finding per declaration, each with the fingerprints of its
// first rows, and the rows it skipped as damaged: their count and the
// fingerprints of the first.
func (p *passTable) rows(rows *bbolt.Bucket) (found []finding, damaged DamagedRows) {
	cur := rows.Cursor()
	for key, v := cur.First(); key != nil; key, v = cur.Next() {
		if passRowHook != nil {
			passRowHook()
		}
		var members []piece
		bad := v == nil // a nested bucket at a row key is damage
		if !bad {
			members, bad = roundTripRow(p, v)
		}
		if bad {
			damaged.Count++
			damaged.Keys = appendKey(damaged.Keys, p.fp(key))
		}
		for _, m := range members {
			f := newFinding(FindingDescriptor, m)
			i := slices.IndexFunc(found, func(g finding) bool { return bytes.Equal(g.raw(), f.raw()) })
			if i < 0 {
				found, i = append(found, f), len(found)
			}
			found[i].keys = appendKey(found[i].keys, p.fp(key))
		}
	}
	return found, damaged
}

// appendKey appends fp to keys while they hold fewer than maxFindingKeys.
func appendKey(keys []string, fp string) []string {
	if len(keys) < maxFindingKeys {
		keys = append(keys, fp)
	}
	return keys
}

func newPassTable(stored []member, built map[string]builtMember) *passTable {
	members := make([]member, 0, len(built))
	for _, m := range built {
		members = append(members, m.member)
	}
	return &passTable{types: built, stored: newDescTree(stored), built: newDescTree(members)}
}

// descTree is a descriptor's members by path.
type descTree struct {
	kinds  map[string]string // each member's kind
	cycles map[string]string // a member whose type recurses, to the ancestor holding its members
}

func newDescTree(members []member) descTree {
	t := descTree{kinds: map[string]string{}, cycles: map[string]string{}}
	for _, m := range members {
		segs := m.path.segments()
		if n := len(segs); n > 0 && segs[n-1][0] == segCycle {
			level, _ := binary.Uvarint([]byte(segs[n-1][1:]))
			if parent := segs[:n-1]; level <= uint64(len(parent)) {
				t.cycles[joinSegments(parent)] = joinSegments(parent[:uint64(len(parent))-level])
			}
			continue
		}
		t.kinds[m.path.segs] = m.kind
	}
	return t
}

// child answers the path below at that an object member name, or an
// element when elem is true, takes in t, and the segment kind it took;
// ok is false when t describes nothing there.
func (t descTree) child(at string, inTree bool, name string, elem bool) (path string, seg byte, ok bool) {
	if !inTree {
		return "", 0, false
	}
	if ancestor, cycles := t.cycles[at]; cycles {
		at = ancestor
	}
	p := Path{segs: at}
	switch k := strings.TrimPrefix(t.kinds[at], "?"); {
	case elem && k == kindArray:
		p, seg = p.Elem(), segElem
	case !elem && k == kindMap:
		p, seg = p.MapValue(), segMap
	case !elem && k == kindObject:
		p, seg = p.Member(name), segName
	default:
		return "", 0, false
	}
	_, ok = t.kinds[p.segs]
	return p.segs, seg, ok
}

// bind answers the path below at that the keyed segment seg takes in t,
// and for a name segment the name t declares there whose fingerprint
// under fp seg holds; ok is false when t describes nothing there or
// describes another kind.
func (t descTree) bind(at string, inTree bool, seg string, fp func([]byte) string) (path, name string, ok bool) {
	if !inTree {
		return "", "", false
	}
	if ancestor, cycles := t.cycles[at]; cycles {
		at = ancestor
	}
	p := Path{segs: at}
	switch k := strings.TrimPrefix(t.kinds[at], "?"); {
	case seg[0] == segElem && k == kindArray:
		p = p.Elem()
	case seg[0] == segMap && k == kindMap:
		p = p.MapValue()
	case seg[0] == segName && k == kindObject:
		if name, ok = t.declaredName(at, seg[1:], fp); !ok {
			return "", "", false
		}
		p = p.Member(name)
	default:
		return "", "", false
	}
	_, ok = t.kinds[p.segs]
	return p.segs, name, ok
}

// declaredName answers the one member name t declares directly below at
// whose fingerprint under fp is want; two such names bind neither.
func (t descTree) declaredName(at, want string, fp func([]byte) string) (name string, ok bool) {
	for path := range t.kinds {
		rest, below := strings.CutPrefix(path, at)
		if !below || rest == "" {
			continue
		}
		segs := Path{segs: rest}.segments()
		if len(segs) != 1 || segs[0][0] != segName || fp([]byte(segs[0][1:])) != want {
			continue
		}
		if ok {
			return "", false
		}
		name, ok = segs[0][1:], true
	}
	return name, ok
}

// passPos is a position in a stored row: its typed path as stored, and
// the descriptor paths of the stored and the build's descriptor that
// describe it.
type passPos struct {
	path              Path
	stored, built     string
	inStored, inBuilt bool
}

func (p *passTable) root() passPos {
	_, s := p.stored.kinds[""]
	_, b := p.built.kinds[""]
	return passPos{inStored: s, inBuilt: b}
}

// step answers the position of at's member name, or of its element when
// elem is true; a member of a stored map is its map value.
func (p *passTable) step(at passPos, name string, elem bool) passPos {
	var n passPos
	var seg byte
	n.stored, seg, n.inStored = p.stored.child(at.stored, at.inStored, name, elem)
	n.built, _, n.inBuilt = p.built.child(at.built, at.inBuilt, name, elem)
	switch {
	case elem:
		n.path = at.path.Elem()
	case seg == segMap:
		n.path = at.path.MapValue()
	default:
		n.path = at.path.Member(name)
	}
	return n
}

// exempted reports whether a discard is authorised at or below at.
func (p *passTable) exempted(at passPos) bool {
	return slices.ContainsFunc(p.exempt, func(e Path) bool { return strings.HasPrefix(at.path.segs, e.segs) })
}

// builtKind answers the build's kind at at, nullability stripped, or "".
func (p *passTable) builtKind(at passPos) string {
	if !at.inBuilt {
		return ""
	}
	return strings.TrimPrefix(p.built.kinds[at.built], "?")
}

// roundTripRow decodes row b through the table's codec and encodes it
// again, answering each finding's member, or damaged for bytes that are
// not one JSON value.
func roundTripRow(p *passTable, b []byte) (findings []piece, damaged bool) {
	if !json.Valid(b) {
		return nil, true
	}
	r := &roundTrip{p: p}
	stored, root := parseJSON(b), p.root()
	v, err := p.decode(b)
	if err != nil {
		r.lossy(root, stored, func(inner []byte) []byte { return inner })
		return r.found, false
	}
	out, err := p.encode(v)
	if err != nil {
		r.report(root, passLossy) // a row this build cannot write back
		return r.found, false
	}
	r.keep(root, stored, parseJSON(out))
	return r.found, false
}

// roundTrip collects one row's findings.
type roundTrip struct {
	p     *passTable
	found []piece
}

func (r *roundTrip) report(at passPos, kind string) {
	m := memberPiece(r.p.ns, r.p.table, at.path, kind)
	if !slices.ContainsFunc(r.found, func(f piece) bool { return f.name == m.name && f.revision == m.revision }) {
		r.found = append(r.found, m)
	}
}

// keep reports each member s holds at or below at that re, its
// re-encoding, does not hold at the same path with an equal value.
func (r *roundTrip) keep(at passPos, s, re jsonNode) {
	p := r.p
	switch {
	case p.exempted(at):
	case strings.HasPrefix(p.builtKind(at), "opaque:"):
		if !s.equal(re) && !p.sameLeaf(at, s, re) {
			r.report(at, passNotKept)
		}
	case s.kind == '{' && re.kind == '{':
		r.keepMembers(at, s, re)
	case s.kind == '[' && re.kind == '[':
		for i, e := range s.elems {
			child := p.step(at, "", true)
			switch {
			case i < len(re.elems):
				r.keep(child, e, re.elems[i])
			case !p.exempted(child):
				r.report(child, passNotKept)
			}
		}
	case !s.equal(re):
		r.report(at, passNotKept)
	}
}

// keepMembers is keep over two objects: each stored member matches the
// re-encoding's member of its name and occurrence.
func (r *roundTrip) keepMembers(at passPos, s, re jsonNode) {
	byName, seen := re.byName(), map[string]int{}
	for _, m := range s.members {
		child := r.p.step(at, m.name, false)
		positions, n := byName[m.name], seen[m.name]
		seen[m.name]++
		switch {
		case n < len(positions):
			r.keep(child, m.value, re.members[positions[n]].value)
		case !r.p.exempted(child) && !r.p.omitted(child, m.value):
			r.report(child, passNotKept)
		}
	}
}

// lossy reports each deepest member at or below at, of value v, that the
// decode refuses alone in the document wrap builds around it; at itself
// when none is.
func (r *roundTrip) lossy(at passPos, v jsonNode, wrap func([]byte) []byte) {
	reported := false
	if composite(r.p.builtKind(at)) {
		for _, m := range v.members {
			name := m.name
			reported = r.lossyIn(r.p.step(at, name, false), m.value, func(inner []byte) []byte {
				b := append(appendJSONString([]byte{'{'}, name), ':')
				return wrap(append(append(b, inner...), '}'))
			}) || reported
		}
		for i, e := range v.elems {
			if m := r.p.types[at.built]; m.fixed && i >= m.length {
				break // the decode skips elements past a fixed array's length
			}
			reported = r.lossyIn(r.p.step(at, "", true), e, func(inner []byte) []byte {
				return wrap(append(append([]byte{'['}, inner...), ']'))
			}) || reported
		}
	}
	if !reported {
		r.report(at, passLossy)
	}
}

// lossyIn descends to at when the decode refuses v alone, and reports
// whether it did.
func (r *roundTrip) lossyIn(at passPos, v jsonNode, wrap func([]byte) []byte) bool {
	if _, err := r.p.decode(wrap(v.appendTo(nil))); err == nil {
		return false
	}
	r.lossy(at, v, wrap)
	return true
}

// omitted reports whether the build's emission policy omits the member
// at at holding v: v decodes to the omitted value and is not a null on a
// non-nullable member.
func (p *passTable) omitted(at passPos, v jsonNode) bool {
	m, ok := p.types[at.built]
	if !at.inBuilt || !ok || m.typ == nil || !m.omitEmpty && m.omitZero == omitNone {
		return false
	}
	if v.kind == 'n' && !strings.HasPrefix(m.kind, "?") {
		return false
	}
	val := reflect.New(m.typ)
	dec := json.NewDecoder(bytes.NewReader(v.appendTo(nil)))
	dec.UseNumber()
	if dec.Decode(val.Interface()) != nil {
		return false
	}
	return m.omitEmpty && emptyValue(val.Elem()) || m.omitZero != omitNone && zeroValue(val.Elem(), m.omitZero)
}

// emptyValue is encoding/json's omitempty test.
func emptyValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Array, reflect.Map, reflect.Slice, reflect.String:
		return v.Len() == 0
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Interface, reflect.Pointer:
		return v.IsZero()
	default:
		return false
	}
}

// zeroValue is encoding/json's omitzero test, through the type's IsZero
// method under omitIsZero; v is addressable.
func zeroValue(v reflect.Value, mode byte) bool {
	if mode != omitIsZero {
		return v.IsZero()
	}
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return true
	}
	isZero := v.MethodByName("IsZero")
	if !isZero.IsValid() {
		isZero = v.Addr().MethodByName("IsZero")
	}
	return isZero.Call(nil)[0].Bool()
}

// sameLeaf reports whether s and re decode to equal values of the opaque
// leaf's Go type at at, by its Equal method, else reflect.DeepEqual; a
// null is never equal to a value.
func (p *passTable) sameLeaf(at passPos, s, re jsonNode) bool {
	t := p.types[at.built].typ
	if t == nil || s.kind == 'n' || re.kind == 'n' {
		return false
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	a, b := reflect.New(t), reflect.New(t)
	if json.Unmarshal(s.appendTo(nil), a.Interface()) != nil || json.Unmarshal(re.appendTo(nil), b.Interface()) != nil {
		return false
	}
	if eq := a.Elem().MethodByName("Equal"); eq.IsValid() {
		if ft := eq.Type(); ft.NumIn() == 1 && ft.In(0) == t && ft.NumOut() == 1 && ft.Out(0).Kind() == reflect.Bool {
			return eq.Call([]reflect.Value{b.Elem()})[0].Bool()
		}
	}
	return reflect.DeepEqual(a.Elem().Interface(), b.Elem().Interface())
}

// jsonNode is one JSON value, its object members kept in order with
// every repeated name.
type jsonNode struct {
	text    string // a string's unescaped text, a number's literal
	members []jsonMember
	elems   []jsonNode
	kind    byte // '{', '[', '"', '0' for a number, 't', 'f' or 'n'
}

type jsonMember struct {
	name  string
	value jsonNode
}

// parseJSON reads b, which json.Valid accepts.
func parseJSON(b []byte) jsonNode {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	return readNode(dec)
}

func readNode(dec *json.Decoder) jsonNode {
	tok, _ := dec.Token()
	switch t := tok.(type) {
	case json.Delim:
		n := jsonNode{kind: '['}
		if t == '{' {
			n.kind = '{'
		}
		for dec.More() {
			if n.kind == '[' {
				n.elems = append(n.elems, readNode(dec))
				continue
			}
			name, _ := dec.Token()
			s, _ := name.(string)
			n.members = append(n.members, jsonMember{name: s, value: readNode(dec)})
		}
		_, _ = dec.Token() // the closing delimiter
		return n
	case string:
		return jsonNode{kind: '"', text: t}
	case json.Number:
		return jsonNode{kind: '0', text: string(t)}
	case bool:
		if t {
			return jsonNode{kind: 't'}
		}
		return jsonNode{kind: 'f'}
	}
	return jsonNode{kind: 'n'}
}

func (n *jsonNode) appendTo(b []byte) []byte {
	switch n.kind {
	case '{':
		b = append(b, '{')
		for i := range n.members {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(appendJSONString(b, n.members[i].name), ':')
			b = n.members[i].value.appendTo(b)
		}
		return append(b, '}')
	case '[':
		b = append(b, '[')
		for i := range n.elems {
			if i > 0 {
				b = append(b, ',')
			}
			b = n.elems[i].appendTo(b)
		}
		return append(b, ']')
	case '"':
		return appendJSONString(b, n.text)
	case '0':
		return append(b, n.text...)
	case 't':
		return append(b, "true"...)
	case 'f':
		return append(b, "false"...)
	}
	return append(b, "null"...)
}

func appendJSONString(b []byte, s string) []byte {
	q, _ := json.Marshal(s)
	return append(b, q...)
}

// byName answers the positions of an object's members by name, in order.
func (n *jsonNode) byName() map[string][]int {
	out := make(map[string][]int, len(n.members))
	for i, m := range n.members {
		out[m.name] = append(out[m.name], i)
	}
	return out
}

// equal compares two JSON values: strings by their text, numbers as
// decimals, objects by name and occurrence, arrays by position.
func (n *jsonNode) equal(o jsonNode) bool {
	if n.kind != o.kind || len(n.members) != len(o.members) || len(n.elems) != len(o.elems) {
		return false
	}
	switch n.kind {
	case '{':
		byName, seen := o.byName(), map[string]int{}
		for _, m := range n.members {
			positions, i := byName[m.name], seen[m.name]
			seen[m.name]++
			if i >= len(positions) || !m.value.equal(o.members[positions[i]].value) {
				return false
			}
		}
	case '[':
		for i := range n.elems {
			if !n.elems[i].equal(o.elems[i]) {
				return false
			}
		}
	case '"':
		return n.text == o.text
	case '0':
		return sameNumber(n.text, o.text)
	}
	return true
}

// sameNumber reports whether two JSON number literals are one decimal
// value: 1.0 equals 1 and 1e2 equals 100.
func sameNumber(a, b string) bool {
	an, ad, ae := decimal(a)
	bn, bd, be := decimal(b)
	return an == bn && ad == bd && ae.Cmp(be) == 0
}

// decimal answers a JSON number literal as its sign, its significant
// digits and the power of ten scaling them; zero is "0" scaled by 1.
func decimal(num string) (neg bool, digits string, exp *big.Int) {
	neg = strings.HasPrefix(num, "-")
	mantissa, e, _ := strings.Cut(strings.ToLower(strings.TrimPrefix(num, "-")), "e")
	whole, frac, _ := strings.Cut(mantissa, ".")
	exp = new(big.Int)
	if e != "" {
		exp.SetString(e, 10)
	}
	exp.Sub(exp, big.NewInt(int64(len(frac))))
	digits = strings.TrimLeft(whole+frac, "0")
	trimmed := strings.TrimRight(digits, "0")
	if trimmed == "" {
		return false, "0", new(big.Int)
	}
	return neg, trimmed, exp.Add(exp, big.NewInt(int64(len(digits)-len(trimmed))))
}
