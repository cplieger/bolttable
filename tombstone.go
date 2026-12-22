package bolttable

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// RemovalKind names what a Removal removes.
type RemovalKind uint8

// The kinds of Removal.
const (
	RemoveIndex   RemovalKind = iota + 1 // a unique index; a non-unique one needs no removal
	RemoveCascade                        // a cascade whose parent is this table
	RemoveExpiry                         // an expiry declaration
)

// Removal is a tombstone: it removes one stored constraint of a table for
// good, and records a reservation that refuses the open of any build
// declaring the removed constraint again.
type Removal struct {
	// Name is the removed declaration's name.
	Name string
	// Revision is the removed declaration's revision as stored. Kind,
	// Name and Revision are the whole binding.
	Revision string
	Kind     RemovalKind
}

// Remove declares a tombstone on t, before its schema is sealed. It
// answers ErrMisuse for a Kind outside RemovalKind's constants, a Name
// outside the declaration ID rules, or a Revision that is empty or
// outside the declared-revision rules; the seal answers ErrMisuse for one
// Removal declared twice.
func (t *Table[K, V]) Remove(r Removal) error {
	d := t.table()
	if d == nil {
		return fmt.Errorf("%w: removal %q: the table is nil or was not made by DefineTable", ErrMisuse, r.Name)
	}
	s := d.ns.schema
	if err := s.refuse(nil); err != nil {
		return err
	}
	if rule := d.checkRemoval(r); rule != "" {
		return s.refuse(fmt.Errorf("%w: removal %q of table %q: %s", ErrMisuse, r.Name, d.id, rule))
	}
	d.removals = append(d.removals, r)
	return nil
}

func (d *tableDef) checkRemoval(r Removal) string {
	switch {
	case d.ns.schema.sealed.Load():
		return errSealed
	case r.Kind < RemoveIndex || r.Kind > RemoveExpiry:
		return fmt.Sprintf("kind %d is not a RemovalKind", r.Kind)
	case !validID(r.Name):
		return "a name " + idChars
	case r.Revision == "":
		return "a removed declaration's revision is never empty"
	}
	if rule := checkRevision(r.Revision); rule != "" {
		return fmt.Sprintf("revision %q: %s", r.Revision, rule)
	}
	return ""
}

// repeatedRemovals answers a seal refusal for each Removal d declares
// twice.
func (d *tableDef) repeatedRemovals() []string {
	var out []string
	seen := make(map[Removal]bool, len(d.removals))
	for _, r := range d.removals {
		if seen[r] {
			out = append(out, fmt.Sprintf("table %q: removal (kind %d) %q revision %q is declared twice", d.id, r.Kind, r.Name, r.Revision))
		}
		seen[r] = true
	}
	return out
}

// Dropped declares a JSON member removed for good from a table's values.
type Dropped struct {
	// Path is the member's typed path, which SchemaGolden prints:
	// bolttable.Member("meta").Member("hold") for "meta"."hold". Its
	// names match the stored member exactly, so Member("hold") never
	// covers "Hold".
	Path Path
	// Revision is the table's value codec revision the member is dropped
	// under, as the codec reports it ("3+j1" for JSONOptions.Revision
	// "3"); the drop applies and reserves only while the table's value
	// codec revision equals it.
	Revision string
}

// checkDropped answers the rule the first refused drop breaks, or "".
// members is the declared type's description and revision the codec's
// reported revision.
func checkDropped(members []member, revision string, drops []Dropped) string {
	for i, dr := range drops {
		segs := dr.Path.segments()
		switch {
		case len(segs) == 0:
			return "a Dropped path is never the root"
		case slices.Contains(segs, string(segName)):
			return fmt.Sprintf("Dropped %s: a name segment is empty", dr.Path)
		case dr.Revision == "":
			return fmt.Sprintf("Dropped %s: the revision is empty", dr.Path)
		case slices.Contains(drops[:i], dr):
			return fmt.Sprintf("Dropped %s revision %q is repeated", dr.Path, dr.Revision)
		case dr.Revision != revision:
			continue
		}
		if _, ok := declaredKind(members, segs, true); ok {
			return fmt.Sprintf("Dropped %s: the build's type declares it under revision %q, names folded as encoding/json folds them", dr.Path, revision)
		}
		prefix := segs[:len(segs)-1]
		kind, _ := declaredKind(members, prefix, false)
		if !composite(kind) && !slices.ContainsFunc(drops, func(o Dropped) bool {
			return o.Revision == revision && slices.Equal(o.Path.segments(), prefix)
		}) {
			return fmt.Sprintf("Dropped %s: its prefix names no object, slice or map of the build's type and no other Dropped of revision %q", dr.Path, revision)
		}
	}
	return ""
}

// declaredKind answers the kind members declare at the path of segs, a
// cycle member standing for the ancestor it names, with name segments
// folded as encoding/json folds them when fold is set.
func declaredKind(members []member, segs []string, fold bool) (string, bool) {
	m, ok := child(members, nil, "", false)
	var at []string
	for _, seg := range segs {
		if !ok {
			return "", false
		}
		if m, ok = child(members, at, seg, fold); ok {
			at = m.path.segments()
			if c, cycle := child(members, at, string(segCycle), false); cycle {
				at = at[:len(at)-cycleLevel(c)]
			}
		}
	}
	return m.kind, ok
}

// child answers the member one segment below at whose last segment
// matches seg; seg "" names the root and a lone cycle kind byte any
// cycle segment.
func child(members []member, at []string, seg string, fold bool) (member, bool) {
	for _, m := range members {
		ms := m.path.segments()
		switch {
		case seg == "":
			if len(ms) == 0 {
				return m, true
			}
		case len(ms) != len(at)+1 || !slices.Equal(ms[:len(at)], at):
		case seg == string(segCycle):
			if ms[len(at)][0] == segCycle {
				return m, true
			}
		case ms[len(at)][0] != segCycle && sameSegment(ms[len(at)], seg, fold):
			return m, true
		}
	}
	return member{}, false
}

// cycleLevel answers the ancestor count a cycle member's segment names.
func cycleLevel(m member) int {
	segs := m.path.segments()
	r := byteReader{b: []byte(segs[len(segs)-1][1:])}
	return int(r.uvarint()) //nolint:gosec // G115: the walk records a level below the member's depth
}

func sameSegment(a, b string, fold bool) bool {
	if !fold || a[0] != segName || b[0] != segName {
		return a == b
	}
	return foldName(a[1:]) == foldName(b[1:])
}

// foldName is encoding/json's case folding of a member name: ASCII
// letters upper-cased, every other rune mapped to the smallest rune of its
// simple fold orbit (encoding/json's fold.go).
func foldName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r < utf8.RuneSelf {
			if 'a' <= r && r <= 'z' {
				r -= 'a' - 'A'
			}
			b.WriteRune(r)
			continue
		}
		r2 := unicode.SimpleFold(r)
		for r2 > r {
			r, r2 = r2, unicode.SimpleFold(r2)
		}
		b.WriteRune(r2)
	}
	return b.String()
}

// The reservation record kinds of the manifest's core section.
const (
	recordRemoval byte = 't'
	recordDrop    byte = 'm'
)

// reservations answers d's reservation records: those of its table entry
// and those of its namespace-scoped entry (a removed cascade's), each
// sorted by record bytes. A drop records only under d's value codec
// revision.
func (d *tableDef) reservations() (table, namespace [][]byte) {
	for _, r := range d.removals {
		b := removalRecord(r.Kind, r.Name, r.Revision)
		if r.Kind == RemoveCascade {
			namespace = append(namespace, appendString(b, d.id))
			continue
		}
		table = append(table, b)
	}
	for _, dr := range d.dropped {
		if dr.Revision == d.valueRevision {
			table = append(table, dropRecord(dr))
		}
	}
	slices.SortFunc(table, bytes.Compare)
	slices.SortFunc(namespace, bytes.Compare)
	return table, namespace
}

func dropRecord(dr Dropped) []byte {
	return appendString(appendString([]byte{recordDrop}, dr.Path.segs), dr.Revision)
}

func reservedMember(p Path, revision string) string {
	return "member " + p.String() + " (reserved under revision " + revision + ")"
}

// removalRecord is the reservation record of a removal of kind, name and
// revision; a cascade's appends its parent table ID.
func removalRecord(kind RemovalKind, name, revision string) []byte {
	return appendString(appendString([]byte{recordRemoval, byte(kind)}, name), revision)
}

// appendRecords appends a count of records, then each length-delimited.
func appendRecords(b []byte, records [][]byte) []byte {
	b = appendCount(b, len(records))
	for _, rec := range records {
		b = appendBytes(b, rec)
	}
	return b
}

// readReservations reads a count of reservation records, each valid for
// a table entry or, with namespace set, the namespace-scoped entry, in
// strictly ascending byte order.
func readReservations(r *byteReader, namespace bool) ([][]byte, bool) {
	n := r.count()
	out := make([][]byte, 0, n)
	for range n {
		rec := r.bytes()
		if r.bad || !validReservation(rec, namespace) || (len(out) > 0 && bytes.Compare(out[len(out)-1], rec) >= 0) {
			return nil, false
		}
		out = append(out, rec)
	}
	return out, !r.bad
}

func validReservation(rec []byte, namespace bool) bool {
	r := byteReader{b: rec}
	switch r.byte1() {
	case recordRemoval:
		kind := RemovalKind(r.byte1())
		r.str()
		r.str()
		switch {
		case kind == RemoveCascade && namespace:
			r.str()
		case namespace || kind < RemoveIndex || kind > RemoveExpiry || kind == RemoveCascade:
			return false
		}
	case recordDrop:
		if namespace || !validPath(r.bytes()) {
			return false
		}
		r.str()
	default:
		return false
	}
	return r.end()
}

// validPath reports whether segs are a stored member path: one or more
// segments, each a name, an element or a map value.
func validPath(segs []byte) bool {
	r := byteReader{b: segs}
	for n := 0; ; n++ {
		if len(r.b) == 0 {
			return n > 0 && !r.bad
		}
		seg := r.bytes()
		if r.bad || len(seg) == 0 {
			return false
		}
		if seg[0] != segName && ((seg[0] != segElem && seg[0] != segMap) || len(seg) > 1) {
			return false
		}
	}
}
