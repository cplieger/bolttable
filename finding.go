package bolttable

import (
	"bytes"
	"cmp"
	"slices"
	"strconv"
	"strings"

	"go.etcd.io/bbolt"
)

// Keep stored identities scoped and raw until rendering so deduplication
// and sorting are independent of redacted display names.
type finding struct {
	reason FindingReason
	decl   []piece
	keys   []string
}

// Keep journaled piece kind values stable so existing records decode.
type pieceKind byte

const (
	pieceText      pieceKind = 0 // verbatim. Use fixed text, declared metadata, or numbers.
	pieceDeclared  pieceKind = 1 // name and revision identify the declaration
	pieceNamespace pieceKind = 2
	pieceTable     pieceKind = 3
	pieceDerived   pieceKind = 4 // an index or counter of table ns/table; side is its kind byte
	pieceCascade   pieceKind = 5 // a cascade of a table of namespace ns; table is its whole identity
	pieceCodec     pieceKind = 6 // the key (side 'k') or value codec of table ns/table
	pieceSection   pieceKind = 7 // a feature section this build does not know
	pieceMember    pieceKind = 8 // name is typed path, revision is loss (empty on kind change)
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

func (d *tableDef) cascadePiece(cs *cascadeDef) piece {
	return piece{kind: pieceCascade, ns: d.ns.id, table: string(cs.identity()), name: cs.name, revision: cs.revision}
}

func memberPiece(ns, table string, path Path, loss string) piece {
	return piece{kind: pieceMember, ns: ns, table: table, name: path.segs, revision: loss}
}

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

// Keep raw's layout in sync with readFinding so stored pieces decode.
func (p *piece) raw(b []byte) []byte {
	b = append(b, byte(p.kind), p.side)
	for _, s := range []string{p.ns, p.table, p.name, p.revision} {
		b = appendString(b, s)
	}
	return b
}

// Fingerprint member names to keep raw names out of paths in new journal records.
func (p *piece) stored(fp func([]byte) string) piece {
	q := *p
	if q.kind == pieceMember {
		q.name = keyedPath(q.name, fp)
	}
	return q
}

// Reject pieceText because it prints a stored name verbatim.
// Reject pieceDeclared because the record omits its display text.
// memberText can print names and loss labels verbatim. Require
// fingerprint syntax for names and a known label if present.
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

func compareFindings(a, b finding) int {
	return cmp.Or(cmp.Compare(a.reason, b.reason), bytes.Compare(a.raw(), b.raw()))
}

func appendFinding(fs []finding, f finding) []finding {
	for _, g := range fs {
		if bytes.Equal(g.raw(), f.raw()) {
			return fs
		}
	}
	return append(fs, f)
}

// Use the file's fingerprint key when binding member names. Set keyed
// for journaled findings so their member names are not hashed again.
type renderer struct {
	s     *Schema
	key   fingerprintKey
	keyed bool
}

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

func (s *Schema) render(p *piece) string {
	r := renderer{s: s}
	return r.render(p, "")
}

// Resolve stored names against declarations in their original scope.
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

func (s *Schema) memberTree(ns, id string) descTree {
	d := s.tableOf(ns, id)
	if d == nil {
		return descTree{}
	}
	members, _ := decodeD1([]byte(d.desc.bytes))
	return newDescTree(members)
}

func memberText(segs, loss string, t descTree, fp func([]byte) string) string {
	text := "member " + memberPath(segs, t, fp)
	if loss != "" {
		text += " (" + loss + ")"
	}
	return text
}

// The caller supplies fingerprint-form names. From the first failed
// binding onward, render the supplied name segments verbatim.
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

// Cascade reservations span the namespace, so search every table in it.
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
