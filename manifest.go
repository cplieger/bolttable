package bolttable

import (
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

// manifest is one namespace's stored contract: items 1 to 3 (the header,
// the namespace ID and its feature sections) enter the declaration digest;
// item 4 (its name and table records) does not.
type manifest struct {
	namespace string
	name      string
	tables    []tableEntry  // the core section's table entries, by table ID
	records   []tableRecord // item 4, one per table entry, by table ID
	others    []section     // the sections this build does not know, as stored
	clearable bool
}

// tableEntry is a table's identity in the core section.
type tableEntry struct {
	id            string
	keyFormat     string
	keyRevision   string
	valueFormat   string
	valueRevision string
	clearGroup    string
	desc          []byte
	descFormat    byte
	prefix        byte
}

// tableRecord is a table's fields outside the digest.
type tableRecord struct {
	id         string
	name       string
	generation uint64
	silent     bool
	sealed     bool
}

// manifestOf is the manifest the build declares for ns, each table at the
// generation generations names (zero when absent).
func (s *Schema) manifestOf(ns *Namespace, generations map[string]uint64) *manifest {
	m := &manifest{namespace: ns.id, name: ns.name, clearable: ns.clearable}
	for _, d := range s.tables {
		if d.ns != ns {
			continue
		}
		m.tables = append(m.tables, tableEntry{
			id: d.id, prefix: d.prefix, keyFormat: d.keyFormat, keyRevision: d.keyRevision,
			valueFormat: d.valueFormat, valueRevision: d.valueRevision, clearGroup: d.clearGroup,
			descFormat: d.desc.format, desc: []byte(d.desc.bytes),
		})
		m.records = append(m.records, tableRecord{id: d.id, name: d.name, generation: generations[d.id], silent: d.silent, sealed: d.sealed})
	}
	slices.SortFunc(m.tables, func(a, b tableEntry) int { return strings.Compare(a.id, b.id) })
	slices.SortFunc(m.records, func(a, b tableRecord) int { return strings.Compare(a.id, b.id) })
	return m
}

// encode answers the stored bytes and the length of items 1 to 3, which
// the declaration digest covers.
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

// coreBody frames the namespace-scoped entry (the kind, then no cascade
// and no cascade reservation) and each table's entry.
func (m *manifest) coreBody() []byte {
	entries := make([]scopedEntry, 0, 1+len(m.tables))
	entries = append(entries, scopedEntry{scope: "", body: []byte{boolByte(m.clearable), 0, 0}})
	for i := range m.tables {
		t := &m.tables[i]
		var b []byte
		for _, f := range []string{t.id, string([]byte{t.prefix}), t.keyFormat, t.keyRevision, t.valueFormat, t.valueRevision, t.clearGroup} {
			b = appendString(b, f)
		}
		b = appendCount(b, 0) // derived structures and constraints
		b = appendCount(b, 0) // reservations
		b = append(b, t.descFormat)
		entries = append(entries, scopedEntry{scope: t.id, body: appendBytes(b, t.desc)})
	}
	return appendEntries(nil, entries)
}

// decodeManifest reads the manifest stored under key. A header this build
// does not know answers ErrFormat; any other value that does not split by
// the encoding's rules, or names another namespace, answers a
// *CorruptError CorruptManifest naming key.
func decodeManifest(key string, b []byte) (*manifest, error) {
	corrupt := &CorruptError{Namespace: key, What: CorruptManifest}
	if len(b) < len(manifestHeader) {
		return nil, corrupt
	}
	if string(b[:len(manifestHeader)]) != manifestHeader {
		return nil, fmt.Errorf("%w: namespace %q: manifest header %q", ErrFormat, key, b[:len(manifestHeader)])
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

// readSections reads the feature sections, in name order with none
// repeated, and reports whether the core section was among them.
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

// readCore reads the core section: the namespace-scoped entry first, then
// one entry per table, each scoped to its own table ID.
func (m *manifest) readCore(body []byte) bool {
	entries, ok := splitEntries(body)
	if !ok || len(entries) == 0 || entries[0].scope != "" {
		return false
	}
	ns := byteReader{b: entries[0].body}
	m.clearable = ns.flag()
	cascades, cascadeReservations := ns.count(), ns.count()
	if cascades != 0 || cascadeReservations != 0 || !ns.end() {
		return false
	}
	for _, e := range entries[1:] {
		r := byteReader{b: e.body}
		t := tableEntry{id: r.str()}
		prefix := r.bytes()
		t.keyFormat, t.keyRevision, t.valueFormat, t.valueRevision, t.clearGroup = r.str(), r.str(), r.str(), r.str(), r.str()
		derived, reservations := r.count(), r.count()
		t.descFormat = r.byte1()
		t.desc = r.bytes()
		if !r.end() || len(prefix) != 1 || derived != 0 || reservations != 0 || t.id != e.scope {
			return false
		}
		t.prefix = prefix[0]
		m.tables = append(m.tables, t)
	}
	return true
}

// recordsMatch reports whether item 4 holds one record per table entry,
// in table ID order.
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
