package bolttable

import (
	"bytes"
	"cmp"
	"slices"
	"strconv"
	"strings"

	"go.etcd.io/bbolt"
)

// finding is a Finding before publication: its reason, its declaration
// as pieces that keep each stored identity raw with its scope, and the
// row fingerprints. Dedup and sort compare the raw pieces; publish names
// each identity once, as the build declares it at that place.
type finding struct {
	reason FindingReason
	decl   []piece
	keys   []string
}

// pieceKind is a piece's kind. The reset journal stores the kinds
// journaled answers true for, so each keeps its value.
type pieceKind byte

const (
	pieceText      pieceKind = 0 // text printed and compared as is: fixed words, the build's own IDs, and numbers; never a stored name
	pieceDeclared  pieceKind = 1 // the build's own declaration, printed; name and revision the identity it stands for
	pieceNamespace pieceKind = 2 // a stored namespace ID
	pieceTable     pieceKind = 3 // a stored table ID of namespace ns
	pieceDerived   pieceKind = 4 // an index or counter of table ns/table; side is its kind byte
	pieceCascade   pieceKind = 5 // a cascade of a table of namespace ns; table is its whole identity
	pieceCodec     pieceKind = 6 // the key (side 'k') or value codec of table ns/table
	pieceSection   pieceKind = 7 // a feature section this build does not know
	pieceMember    pieceKind = 8 // a member of table ns/table: name is its typed path, revision its loss, empty for a kind change
	pieceFormat    pieceKind = 9 // a stored descriptor format; side is its number
)

type piece struct {
	ns, table      string
	name, revision string
	printed        string // pieceDeclared only; never compared
	kind           pieceKind
	side           byte
}

func literal(s string) piece {
	return piece{kind: pieceText, name: s}
}

func declaredPiece(text, id, revision string) piece {
	return piece{kind: pieceDeclared, name: id, revision: revision, printed: text}
}

func namespacePiece(id string) piece {
	return piece{kind: pieceNamespace, name: id}
}

func tablePiece(ns, id string) piece {
	return piece{kind: pieceTable, ns: ns, name: id}
}

func sectionPiece(name string) piece {
	return piece{kind: pieceSection, name: name}
}

func formatPiece(format byte) piece {
	return piece{kind: pieceFormat, side: format}
}

func newFinding(r FindingReason, decl ...piece) finding {
	return finding{reason: r, decl: decl}
}

func (d *tableDef) derivedPiece(id derivedID) piece {
	return piece{kind: pieceDerived, side: id.kind, ns: d.ns.id, table: d.id, name: id.name, revision: id.revision}
}

func (d *tableDef) codecPiece(side byte, format, revision string) piece {
	return piece{kind: pieceCodec, side: side, ns: d.ns.id, table: d.id, name: format, revision: revision}
}

// cascadePiece is the piece of d's cascade cs.
func (d *tableDef) cascadePiece(cs *cascadeDef) piece {
	return piece{kind: pieceCascade, ns: d.ns.id, table: string(cs.identity()), name: cs.name, revision: cs.revision}
}

// memberPiece is the piece of the member at path of table ns/table, and
// its loss.
func memberPiece(ns, table string, path Path, loss string) piece {
	return piece{kind: pieceMember, ns: ns, table: table, name: path.segs, revision: loss}
}

// keyedPath is the typed path segs with each member name replaced by its
// fingerprint under fp: the form the journal stores, which holds no name
// read from a row.
func keyedPath(segs string, fp func([]byte) string) string {
	var out Path
	for _, s := range (Path{segs: segs}).segments() {
		if s[0] == segName {
			out = out.Member(fp([]byte(s[1:])))
		} else {
			out = out.with(s[0], s[1:])
		}
	}
	return out.segs
}

// raw appends p's identity, every field but printed, to b: its kind and
// side bytes, then ns, table, name and revision. The reset journal stores
// a piece in this layout, a member's path keyed (stored).
func (p *piece) raw(b []byte) []byte {
	b = append(b, byte(p.kind), p.side)
	for _, s := range []string{p.ns, p.table, p.name, p.revision} {
		b = appendString(b, s)
	}
	return b
}

// stored is p as the journal stores it: a member's path keyed under fp.
func (p *piece) stored(fp func([]byte) string) piece {
	q := *p
	if q.kind == pieceMember {
		q.name = keyedPath(q.name, fp)
	}
	return q
}

// journaled reports whether a journal value may hold p: a kind a clear
// trigger takes and that kind's side; for a member, a keyed path and a
// loss the decode pass reports. Only a member's keyed names and loss
// print as stored, so nothing else read from the journal reaches a
// Declaration unbound.
func (p *piece) journaled() bool {
	switch p.kind {
	case pieceFormat:
		return true
	case pieceDerived:
		_, ok := derivedWords[p.side]
		return ok
	case pieceCodec:
		return p.side == 'k' || p.side == 'v'
	case pieceCascade:
		return p.side == 0
	case pieceMember:
		return p.side == 0 && keyedMemberPath(p.name) && slices.Contains([]string{"", passNotKept, passLossy}, p.revision)
	}
	return false
}

// keyedMemberPath reports whether segs splits into element, map value
// and name segments, each name a fingerprint.
func keyedMemberPath(segs string) bool {
	r := byteReader{b: []byte(segs)}
	for len(r.b) > 0 {
		seg := r.bytes()
		switch {
		case r.bad || len(seg) == 0:
			return false
		case seg[0] == segName:
			if !isFingerprint(string(seg[1:])) {
				return false
			}
		case seg[0] != segElem && seg[0] != segMap, len(seg) > 1:
			return false
		}
	}
	return !r.bad
}

// isFingerprint reports whether s has a fingerprint's form: 16 lowercase
// hex digits.
func isFingerprint(s string) bool {
	return len(s) == 16 && strings.Trim(s, "0123456789abcdef") == ""
}

func (f finding) raw() []byte {
	b := appendString(nil, string(f.reason))
	for i := range f.decl {
		b = f.decl[i].raw(b)
	}
	return b
}

// compareFindings orders findings by reason, then by their raw pieces.
func compareFindings(a, b finding) int {
	return cmp.Or(cmp.Compare(a.reason, b.reason), bytes.Compare(a.raw(), b.raw()))
}

// appendFinding appends f to fs unless fs holds it.
func appendFinding(fs []finding, f finding) []finding {
	for _, g := range fs {
		if bytes.Equal(g.raw(), f.raw()) {
			return fs
		}
	}
	return append(fs, f)
}

// renderer publishes the findings of one file as the build s reads it:
// key is the file's fingerprint key, which binds a member's keyed names
// to the names s declares. keyed is true for findings read from the
// journal, whose member paths are keyed already.
type renderer struct {
	s     *Schema
	key   fingerprintKey
	keyed bool
}

// fileKey answers tx's fingerprint key, zero when tx is nil or holds none.
func fileKey(tx *bbolt.Tx) fingerprintKey {
	var k fingerprintKey
	if tx != nil {
		if lib := tx.Bucket(libraryBucket); lib != nil {
			copy(k[:], lib.Get(fpKeyName))
		}
	}
	return k
}

func (r *renderer) publish(f finding) Finding {
	var b strings.Builder
	for i := range f.decl {
		b.WriteString(r.render(&f.decl[i], f.reason))
	}
	return Finding{Reason: f.reason, Declaration: b.String(), Keys: f.keys}
}

// publishAll publishes fs; nil when fs is empty.
func (r *renderer) publishAll(fs []finding) []Finding {
	if len(fs) == 0 {
		return nil
	}
	out := make([]Finding, 0, len(fs))
	for _, f := range fs {
		out = append(out, r.publish(f))
	}
	return out
}

var derivedWords = map[byte]string{'c': "counter", 'i': "index", 'u': "unique index"}

// render names a stored identity of p only where the build declares it
// at that place. A derived structure or a cascade of a reserved finding
// reads "reserved under revision".
func (s *Schema) render(p *piece) string {
	r := renderer{s: s}
	return r.render(p, "")
}

func (r *renderer) render(p *piece, reason FindingReason) string {
	s := r.s
	revision := " (revision "
	if reason == FindingReserved {
		revision = " (reserved under revision "
	}
	switch p.kind {
	case pieceText:
		return p.name
	case pieceDeclared:
		return p.printed
	case pieceFormat:
		return "descriptor format d" + strconv.Itoa(int(p.side))
	case pieceMember:
		segs := p.name
		if !r.keyed {
			segs = keyedPath(segs, r.key.of)
		}
		return memberText(segs, p.revision, s.memberTree(p.ns, p.table), r.key.of)
	case pieceNamespace:
		if s.namespaceOf(p.name) != nil {
			return p.name
		}
	case pieceTable:
		if s.tableOf(p.ns, p.name) != nil {
			return p.name
		}
	case pieceDerived:
		n, rv := bound(p.name, p.revision, s.derivedPairs(p))
		return derivedWords[p.side] + " " + n + revision + rv + ")"
	case pieceCascade:
		n, rv := bound(p.name, p.revision, s.cascadePairs(p.ns))
		return "cascade " + n + revision + rv + ")"
	case pieceCodec:
		return s.codecText(p)
	}
	return unnamed
}

// codecText names the key or value codec of p as its table declares it.
func (s *Schema) codecText(p *piece) string {
	var declared [][2]string
	which := "value"
	if d := s.tableOf(p.ns, p.table); d != nil {
		declared = [][2]string{{d.valueFormat, d.valueRevision}}
		if p.side == 'k' {
			declared = [][2]string{{d.keyFormat, d.keyRevision}}
		}
	}
	if p.side == 'k' {
		which = "key"
	}
	n, r := bound(p.name, p.revision, declared)
	return which + " codec " + n + " (revision " + r + ")"
}

// memberTree is the descriptor tree of table ns/id as s declares it,
// empty when s declares no such table.
func (s *Schema) memberTree(ns, id string) descTree {
	d := s.tableOf(ns, id)
	if d == nil {
		return descTree{}
	}
	members, _ := decodeD1([]byte(d.desc.bytes))
	return newDescTree(members)
}

// memberText is a member's declaration: "member", its keyed path segs
// walked through the build's descriptor tree t, and its loss, when there
// is one, in parentheses.
func memberText(segs, loss string, t descTree, fp func([]byte) string) string {
	text := "member " + memberPath(segs, t, fp)
	if loss != "" {
		text += " (" + loss + ")"
	}
	return text
}

// memberPath prints the keyed path segs through t, the root as "(root)":
// an element "[]", a map value "{}", and a name quoted as the member t
// declares there whose fingerprint under fp it holds, else as that
// fingerprint. Below a segment whose kind is not t's there, every name
// prints as its fingerprint.
func memberPath(segs string, t descTree, fp func([]byte) string) string {
	if segs == "" {
		return "(root)"
	}
	_, in := t.kinds[""]
	at := ""
	var parts []string
	for _, seg := range (Path{segs: segs}).segments() {
		var name string
		at, name, in = t.bind(at, in, seg, fp)
		switch {
		case seg[0] == segElem:
			parts = append(parts, "[]")
		case seg[0] == segMap:
			parts = append(parts, "{}")
		case in:
			parts = append(parts, strconv.Quote(name))
		default:
			parts = append(parts, seg[1:])
		}
	}
	return strings.Join(parts, ".")
}

// derivedPairs answers the name and revision of every structure of p's
// kind its table declares, and for a unique index each index Removal.
func (s *Schema) derivedPairs(p *piece) [][2]string {
	d := s.tableOf(p.ns, p.table)
	if d == nil {
		return nil
	}
	var out [][2]string
	for _, b := range d.derived() {
		if b.kind == p.side {
			out = append(out, [2]string{b.name, b.revision})
		}
	}
	if p.side == 'u' {
		out = append(out, d.removalsOf(RemoveIndex)...)
	}
	return out
}

// cascadePairs answers the name and revision of every cascade and
// cascade Removal the tables of namespace ns declare: a cascade name is
// reserved across its namespace.
func (s *Schema) cascadePairs(ns string) [][2]string {
	var out [][2]string
	for _, d := range s.tables {
		if d.ns.id != ns {
			continue
		}
		for _, cs := range d.cascades {
			out = append(out, [2]string{cs.name, cs.revision})
		}
		out = append(out, d.removalsOf(RemoveCascade)...)
	}
	return out
}

// bound names a stored name and revision as the declared pairs do: the
// name when a pair has it, the revision when that pair has it too, each
// unnamed otherwise.
func bound(name, revision string, declared [][2]string) (n, r string) {
	n, r = unnamed, unnamed
	for _, p := range declared {
		if p[0] == name {
			n = name
			if p[1] == revision {
				r = revision
			}
		}
	}
	return n, r
}
