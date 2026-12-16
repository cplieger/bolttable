package bolttable

import (
	"bytes"
	"cmp"
	"strings"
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

// pieceKind is what a piece names. Text, a declaration and a decode-pass
// member, whose path the pass projected, print as built; every other kind
// is a stored identity that render names only where the build declares it
// at that place.
type pieceKind byte

const (
	pieceText      pieceKind = iota // text printed and compared as is: fixed words, the build's own IDs, and numbers; never a stored name
	pieceDeclared                   // the build's own declaration, printed; name and revision the identity it stands for
	pieceNamespace                  // a stored namespace ID
	pieceTable                      // a stored table ID of namespace ns
	pieceDerived                    // an index or counter of table ns/table; side is its kind byte
	pieceCascade                    // a cascade stored in namespace ns; table is its whole stored identity
	pieceCodec                      // the key (side 'k') or value codec of table ns/table
	pieceSection                    // a feature section this build does not know
	pieceMember                     // a decode-pass member: name is its typed path, revision its loss
)

type piece struct {
	ns, table      string
	name, revision string
	printed        string // pieceDeclared and pieceMember only; never compared
	kind           pieceKind
	side           byte
}

func literal(s string) piece {
	return piece{kind: pieceText, name: s}
}

// declaredPiece is text, the build's own declaration of the identity id
// at revision, compared by that identity.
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

func newFinding(r FindingReason, decl ...piece) finding {
	return finding{reason: r, decl: decl}
}

func (d *tableDef) derivedPiece(id derivedID) piece {
	return piece{kind: pieceDerived, side: id.kind, ns: d.ns.id, table: d.id, name: id.name, revision: id.revision}
}

func (d *tableDef) codecPiece(side byte, format, revision string) piece {
	return piece{kind: pieceCodec, side: side, ns: d.ns.id, table: d.id, name: format, revision: revision}
}

// raw appends p's identity, every field but printed, to b.
func (p *piece) raw(b []byte) []byte {
	b = append(b, byte(p.kind), p.side)
	for _, s := range []string{p.ns, p.table, p.name, p.revision} {
		b = appendString(b, s)
	}
	return b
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

func (s *Schema) publish(f finding) Finding {
	var b strings.Builder
	for i := range f.decl {
		b.WriteString(s.render(&f.decl[i]))
	}
	return Finding{Reason: f.reason, Declaration: b.String(), Keys: f.keys}
}

func (s *Schema) publishAll(fs []finding) []Finding {
	out := make([]Finding, 0, len(fs))
	for _, f := range fs {
		out = append(out, s.publish(f))
	}
	return out
}

var derivedWords = map[byte]string{'c': "counter", 'i': "index", 'u': "unique index"}

func (s *Schema) render(p *piece) string {
	switch p.kind {
	case pieceText:
		return p.name
	case pieceDeclared:
		return p.printed
	case pieceMember:
		return "member " + p.printed + " (" + p.revision + ")"
	case pieceNamespace:
		if s.namespaceOf(p.name) != nil {
			return p.name
		}
	case pieceTable:
		if s.tableOf(p.ns, p.name) != nil {
			return p.name
		}
	case pieceDerived:
		n, r := bound(p.name, p.revision, s.derivedPairs(p))
		return derivedWords[p.side] + " " + n + " (revision " + r + ")"
	case pieceCascade:
		n, r := bound(p.name, p.revision, s.cascadePairs(p.ns))
		return "cascade " + n + " (revision " + r + ")"
	case pieceCodec:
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
	return unnamed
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
