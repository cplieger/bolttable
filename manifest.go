package bolttable

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
)

// manifestHeader is "btm2" and the manifest encoding number 1.
const manifestHeader = "btm2\x01"

type manifest struct {
	namespace           string
	name                string
	tables              []tableEntry  // the core section's table entries, by table ID
	records             []tableRecord // see recordsMatch
	others              []section     // unknown section bytes to preserve
	cascades            [][]byte      // sorted identities for the parent namespace
	cascadeReservations [][]byte      // the namespace-scoped entry's records, sorted
	clearable           bool
}

type tableEntry struct {
	id            string
	keyFormat     string
	keyRevision   string
	valueFormat   string
	valueRevision string
	clearGroup    string
	desc          []byte
	derived       []derivedID // by kind byte, then name
	reservations  [][]byte    // records, sorted
	descFormat    byte
	prefix        byte
}

// On disk, 'c' identifies a counter, 'i' a non-unique index and 'u' a
// unique index.
type derivedID struct {
	name     string
	revision string
	kind     byte
}

func compareDerived(a, b derivedID) int {
	return cmp.Or(cmp.Compare(a.kind, b.kind), strings.Compare(a.name, b.name))
}

// Keep the kind byte unframed and the three strings length-delimited
// to match readDerived.
func (id derivedID) encode(table string) []byte {
	return appendString(appendString(appendString([]byte{id.kind}, table), id.name), id.revision)
}

func readDerived(b []byte, table string) (derivedID, bool) {
	r := byteReader{b: b}
	id := derivedID{kind: r.byte1()}
	owner := r.str()
	id.name, id.revision = r.str(), r.str()
	return id, r.end() && owner == table && (id.kind == 'c' || id.kind == 'i' || id.kind == 'u')
}

type tableRecord struct {
	id         string
	name       string
	generation uint64
	silent     bool
	sealed     bool
}

func (d *tableDef) derived() []derivedID {
	out := make([]derivedID, 0, len(d.indexes)+len(d.counters))
	for _, ix := range d.indexes {
		out = append(out, ix.id())
	}
	for _, c := range d.counters {
		out = append(out, c.id())
	}
	slices.SortFunc(out, compareDerived)
	return out
}

func (s *Schema) manifestOf(ns *Namespace, generations map[string]uint64) *manifest {
	m := &manifest{namespace: ns.id, name: ns.name, clearable: ns.clearable}
	for _, d := range s.tables {
		if d.ns != ns {
			continue
		}
		for _, cs := range d.cascades {
			m.cascades = append(m.cascades, cs.identity())
		}
		reservations, cascades := d.reservations()
		m.cascadeReservations = append(m.cascadeReservations, cascades...)
		m.tables = append(m.tables, tableEntry{
			id: d.id, prefix: d.prefix, keyFormat: d.keyFormat, keyRevision: d.keyRevision,
			valueFormat: d.valueFormat, valueRevision: d.valueRevision, clearGroup: d.clearGroup,
			descFormat: newestFormat, desc: []byte(d.desc.bytes), derived: d.derived(), reservations: reservations,
		})
		m.records = append(m.records, tableRecord{id: d.id, name: d.name, generation: generations[d.id], silent: d.silent, sealed: d.sealed})
	}
	slices.SortFunc(m.cascades, bytes.Compare)
	slices.SortFunc(m.tables, func(a, b tableEntry) int { return strings.Compare(a.id, b.id) })
	slices.SortFunc(m.records, func(a, b tableRecord) int { return strings.Compare(a.id, b.id) })
	slices.SortFunc(m.cascadeReservations, bytes.Compare)
	return m
}

// Leave trailing metadata outside the digest so generation changes
// leave the digest stable.
func (m *manifest) encode() (b []byte, digestEnd int) {
	sections := append([]section{{name: coreSection, body: m.coreBody()}}, m.others...)
	slices.SortFunc(sections, func(a, b section) int { return strings.Compare(a.name, b.name) })
	b = appendString([]byte(manifestHeader), m.namespace)
	b = appendCount(b, len(sections))
	for _, s := range sections {
		b = appendString(b, s.name)
		b = appendBytes(b, s.body)
	}
	digestEnd = len(b)
	b = appendString(b, m.name)
	b = appendCount(b, len(m.records))
	for _, r := range m.records {
		b = appendString(b, r.id)
		b = append(b, boolByte(r.silent), boolByte(r.sealed))
		b = binary.BigEndian.AppendUint64(b, r.generation)
		b = appendString(b, r.name)
	}
	return b, digestEnd
}

func (m *manifest) coreBody() []byte {
	ns := appendCount([]byte{boolByte(m.clearable)}, len(m.cascades))
	for _, id := range m.cascades {
		ns = appendBytes(ns, id)
	}
	entries := make([]scopedEntry, 0, 1+len(m.tables))
	entries = append(entries, scopedEntry{scope: "", body: appendRecords(ns, m.cascadeReservations)})
	for i := range m.tables {
		t := &m.tables[i]
		var b []byte
		for _, f := range []string{t.id, string([]byte{t.prefix}), t.keyFormat, t.keyRevision, t.valueFormat, t.valueRevision, t.clearGroup} {
			b = appendString(b, f)
		}
		b = appendCount(b, len(t.derived))
		for _, id := range t.derived {
			b = appendBytes(b, id.encode(t.id))
		}
		b = appendRecords(b, t.reservations)
		b = append(b, t.descFormat)
		entries = append(entries, scopedEntry{scope: t.id, body: appendBytes(b, t.desc)})
	}
	return appendEntries(nil, entries)
}

// Use the bucket key with manifestFault so errors omit untrusted IDs.
func decodeManifest(s *Schema, key string, b []byte) (*manifest, error) {
	corrupt := s.manifestFault(key, "")
	if len(b) < len(manifestHeader) {
		return nil, corrupt
	}
	if string(b[:len(manifestHeader)]) != manifestHeader {
		return nil, fmt.Errorf("%w: namespace %s: a manifest header this build does not know", ErrFormat, corrupt.Namespace)
	}
	r := byteReader{b: b[len(manifestHeader):]}
	m := &manifest{namespace: r.str()}
	core, ok := m.readSections(&r)
	if !ok {
		return nil, corrupt
	}
	m.name = r.str()
	for range r.count() {
		m.records = append(m.records, tableRecord{id: r.str(), silent: r.flag(), sealed: r.flag(), generation: r.uint64BE(), name: r.str()})
	}
	if !r.end() || !core || m.namespace != key || !m.recordsMatch() {
		return nil, corrupt
	}
	return m, nil
}

func (m *manifest) readSections(r *byteReader) (core, ok bool) {
	prev := ""
	for i := range r.count() {
		s := section{name: r.str(), body: r.bytes()}
		if i > 0 && s.name <= prev {
			return false, false
		}
		prev = s.name
		if s.name == coreSection {
			core = true
			if !m.readCore(s.body) {
				return false, false
			}
			continue
		}
		if _, ok := splitEntries(s.body); !ok {
			return false, false
		}
		m.others = append(m.others, s)
	}
	return core, true
}

func (m *manifest) readCore(body []byte) bool {
	entries, ok := splitEntries(body)
	if !ok || len(entries) == 0 || entries[0].scope != "" {
		return false
	}
	ns := byteReader{b: entries[0].body}
	m.clearable = ns.flag()
	for i := range ns.count() {
		id := ns.bytes()
		if i > 0 && bytes.Compare(m.cascades[i-1], id) >= 0 {
			return false
		}
		m.cascades = append(m.cascades, id)
	}
	if m.cascadeReservations, ok = readReservations(&ns, true); !ok || !ns.end() {
		return false
	}
	tables := map[string]bool{}
	for _, e := range entries[1:] {
		t, ok := readTableEntry(e)
		if !ok {
			return false
		}
		m.tables = append(m.tables, t)
		tables[t.id] = true
	}
	return !slices.ContainsFunc(m.cascades, func(id []byte) bool { return !cascadeIdentityReads(id, tables) })
}

// A cascade belongs to its parent's namespace. A backing index, when
// present, must name the child table.
func cascadeIdentityReads(id []byte, tables map[string]bool) bool {
	r := byteReader{b: id}
	_, parent, child := r.str(), r.str(), r.str()
	backing := r.bytes()
	owner := r.byte1()
	_ = r.str()
	if !r.end() || !tables[parent] || owner > ownerKey {
		return false
	}
	if len(backing) == 0 {
		return true
	}
	b := byteReader{b: backing}
	ixTable, ixName, _ := b.str(), b.str(), b.str()
	return b.end() && ixTable == child && ixName != ""
}

func readTableEntry(e scopedEntry) (tableEntry, bool) {
	r := byteReader{b: e.body}
	t := tableEntry{id: r.str()}
	prefix := r.bytes()
	t.keyFormat, t.keyRevision, t.valueFormat, t.valueRevision, t.clearGroup = r.str(), r.str(), r.str(), r.str(), r.str()
	for i := range r.count() {
		id, ok := readDerived(r.bytes(), t.id)
		if !ok || (i > 0 && compareDerived(t.derived[i-1], id) >= 0) {
			return t, false
		}
		t.derived = append(t.derived, id)
	}
	var ok bool
	t.reservations, ok = readReservations(&r, false)
	t.descFormat = r.byte1()
	t.desc = r.bytes()
	if !ok || !r.end() || len(prefix) != 1 || t.id != e.scope {
		return t, false
	}
	t.prefix = prefix[0]
	return t, true
}

// Require IDs in the same order so comparison can pair entries and
// metadata by position.
func (m *manifest) recordsMatch() bool {
	return slices.EqualFunc(m.tables, m.records, func(t tableEntry, r tableRecord) bool { return t.id == r.id })
}

// DeclarationDigest is one namespace's declaration digest as a build or a
// file holds it, with whether this build declares the namespace.
type DeclarationDigest struct {
	Namespace string   // the namespace ID
	Digest    [32]byte // its declaration digest
	Declared  bool     // this build declares the namespace
}

// Declarations returns the declaration digest of every namespace s
// declares, sorted by namespace ID, each with Declared true. A namespace's
// digest is SHA-256 over its manifest's header, namespace ID and feature
// sections: names, Silent, Sealed and generations are outside it. It seals
// s first and answers Seal's error.
func (s *Schema) Declarations() ([]DeclarationDigest, error) {
	if err := s.Seal(); err != nil {
		return nil, err
	}
	out := make([]DeclarationDigest, 0, len(s.namespaces))
	for _, ns := range s.namespaces {
		b, end := s.manifestOf(ns, nil).encode()
		out = append(out, DeclarationDigest{Namespace: ns.id, Digest: sha256.Sum256(b[:end]), Declared: true})
	}
	slices.SortFunc(out, func(a, b DeclarationDigest) int { return cmp.Compare(a.Namespace, b.Namespace) })
	return out, nil
}

const digestPrefix = "sha256:"

// ParseDigest parses "sha256:" and 64 lowercase hex digits, the form
// FormatDigest prints; any other string answers ErrMisuse.
func ParseDigest(s string) ([32]byte, error) {
	var d [32]byte
	h, ok := strings.CutPrefix(s, digestPrefix)
	if !ok || len(h) != 64 || strings.IndexFunc(h, func(r rune) bool { return (r < '0' || r > '9') && (r < 'a' || r > 'f') }) >= 0 {
		return d, fmt.Errorf("%w: digest %q is not \"sha256:\" and 64 lowercase hex digits", ErrMisuse, s)
	}
	_, err := hex.Decode(d[:], []byte(h))
	return d, err
}

// FormatDigest is ParseDigest's inverse: "sha256:" and 64 lowercase hex
// digits.
func FormatDigest(d [32]byte) string { return digestPrefix + hex.EncodeToString(d[:]) }
