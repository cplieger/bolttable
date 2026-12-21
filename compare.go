package bolttable

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// knownFormats are the descriptor formats this build reads, each with its
// superseded mark: a superseded format's equal answer cannot be trusted,
// so its tables run the decode pass.
var knownFormats = map[byte]bool{descriptorD1: false}

// newestFormat is the descriptor format a commit records for every table
// of a manifest it writes.
var newestFormat = descriptorD1

// storedTable is a table entry of a stored manifest with its record.
type storedTable struct {
	m     *manifest
	entry *tableEntry
	rec   *tableRecord
}

// plan is what the comparison leaves the open's upgrade: each declared
// namespace's manifest when it differs from the stored one, the tables and
// namespaces to create at generation, the structures to stage and the
// stored structures to drop.
type plan struct {
	// at is the At of the commit point's clears; zero when it cleared
	// nothing.
	at time.Time

	manifests     map[string][]byte
	created       []*tableDef
	newNamespaces []*Namespace
	staged        []*stagedTable     // the stored tables whose structures staging builds, in schema order
	dropped       []droppedStructure // the stored structures the commit point drops
	damaged       []DamagedRows      // the rows the decode pass or staging skipped, by table
	cleared       []clearedTable
	sealed        int    // how many stored Sealed tables the build does not declare
	generation    uint64 // the raised file generation; 0 when nothing is created or cleared
	attempt       uint64 // the attempt the upgrade's library transactions ran under; 0 when it wrote nothing
	silentOff     bool   // a stored Silent table is declared without it
}

// empty reports whether the commit point has nothing to write.
func (p *plan) empty() bool {
	return len(p.manifests) == 0 && len(p.created) == 0 && len(p.cleared) == 0 && len(p.staged) == 0 && len(p.dropped) == 0
}

// marks reports whether the commit point logs the one reserved mark: it
// removes rows or turns a table's Silent off.
func (p *plan) marks() bool { return len(p.cleared) > 0 || p.silentOff }

// comparison is one open's run of the rules over the planning read.
type comparison struct {
	tx     *bbolt.Tx
	s      *Schema
	ns     map[string]*manifest
	tables map[string]storedTable
	// decl is the build's declaration of each table ID at the place the
	// file stores it, or anywhere in the build for an ID the file does not
	// store.
	decl    map[string]*tableDef
	diffs   map[[2]string]*difference // by namespace and table ID
	removed map[string]bool           // the stored cascades a tombstone removes, by identity
	blocked []blockedStep
	builds  []*indexDef   // the non-unique indexes staging builds over a kept table's rows
	counts  []*counterDef // the counters staging sums over a kept table's rows
	dropped []droppedStructure
	damaged []DamagedRows

	candidates map[string]*clearCandidate // by table ID
	differing  [][2]string                // the parent and child of each stored cascade the build lacks or declares otherwise
	cleared    []clearedTable             // the tables of every closure that clears
	key        fingerprintKey             // the file's, which keys a member's names
}

// renderer publishes c's findings as its build reads its file.
func (c *comparison) renderer() *renderer {
	return &renderer{s: c.s, key: c.key}
}

// difference is a Difference before publication: its findings.
type difference struct {
	at       Difference // its namespace, table and name; no findings
	findings []finding
}

// undeclaredSealed counts the stored Sealed tables the build does not
// declare in their stored namespace.
func (c *comparison) undeclaredSealed() int {
	n := 0
	for id, st := range c.tables {
		if st.rec.sealed && c.decl[id] == nil {
			n++
		}
	}
	return n
}

// compare decides the open's plan from the stored manifests and s, in tx,
// writing nothing: a *ContractError naming every finding, ErrUpgradeBlocked
// for a step the tag lacks, a *CorruptError for a stored descriptor that
// does not split, or the plan.
func compare(tx *bbolt.Tx, s *Schema, stored []*manifest) (*plan, error) {
	c, created, err := runComparison(tx, s, stored)
	if err != nil {
		return nil, err
	}
	if err := c.refusal(); err != nil {
		return nil, err
	}
	return c.plan(created)
}

// runComparison runs the rules over stored and s, collecting every
// finding and blocked step, and answers the declared tables the file does
// not store; its error is a stored descriptor that does not split.
func runComparison(tx *bbolt.Tx, s *Schema, stored []*manifest) (*comparison, []*tableDef, error) {
	c := newComparison(tx, s, stored)
	for _, ns := range s.namespaces {
		c.compareNamespace(ns)
	}
	var created []*tableDef
	for _, d := range s.tables {
		st, ok := c.tables[d.id]
		switch {
		case ok && st.m.namespace == d.ns.id:
			if err := c.compareTable(d, st); err != nil {
				return nil, nil, err
			}
		case ok:
			c.find(d, FindingReserved, literal("table ID "+d.id+" (held by namespace "), namespacePiece(st.m.namespace), literal(")"))
		case c.ns[d.id] != nil:
			c.find(d, FindingReserved, literal("table ID "+d.id+" (held by namespace "), namespacePiece(d.id), literal(")"))
		default:
			c.newTable(d)
			created = append(created, d)
		}
	}
	c.cascades()
	c.closures()
	return c, created, nil
}

// newComparison is a comparison of s with stored in tx that has found
// nothing yet.
func newComparison(tx *bbolt.Tx, s *Schema, stored []*manifest) *comparison {
	c := &comparison{
		tx: tx, s: s, ns: map[string]*manifest{}, tables: map[string]storedTable{}, key: fileKey(tx),
		diffs: map[[2]string]*difference{}, removed: map[string]bool{}, candidates: map[string]*clearCandidate{},
	}
	for _, m := range stored {
		c.ns[m.namespace] = m
		for i := range m.tables {
			c.tables[m.tables[i].id] = storedTable{m: m, entry: &m.tables[i], rec: &m.records[i]}
		}
	}
	c.decl = map[string]*tableDef{}
	for _, d := range s.tables {
		if st, ok := c.tables[d.id]; !ok || st.m.namespace == d.ns.id {
			c.decl[d.id] = d
		}
	}
	return c
}

// storedAt answers the table the file stores under d's ID in d's
// namespace; ok is false when it stores none there.
func (c *comparison) storedAt(d *tableDef) (storedTable, bool) {
	st, ok := c.tables[d.id]
	return st, ok && st.m.namespace == d.ns.id
}

// readGate is a read-only open's admission of each read, decided by its
// comparison: the tables it refuses or reads as absent, and the indexes
// and counters a writable open of this build would build first.
type readGate struct {
	s        *Schema
	ce       *ContractError
	blocked  map[string][]blockedStep
	cleared  map[string]bool
	building map[*indexDef]bool
	counting map[*counterDef]bool
	created  []*tableDef
}

// readGateOf decides a read-only open's readGate in tx.
func readGateOf(tx *bbolt.Tx, s *Schema, stored []*manifest) (*readGate, error) {
	c, created, err := runComparison(tx, s, stored)
	if err != nil {
		return nil, err
	}
	g := &readGate{s: s, ce: c.contractError(), blocked: map[string][]blockedStep{}, cleared: map[string]bool{}, created: created, building: map[*indexDef]bool{}, counting: map[*counterDef]bool{}}
	for i := range c.blocked {
		g.blocked[c.blocked[i].table] = append(g.blocked[c.blocked[i].table], c.blocked[i])
	}
	for _, ct := range c.cleared {
		g.cleared[ct.d.id] = true
	}
	for _, ix := range c.builds {
		g.building[ix] = true
	}
	for _, ct := range c.counts {
		g.counting[ct] = true
	}
	return g, nil
}

// table answers a read of d, first match wins: the open's *ContractError
// for a difference in the table or its namespace (a blocked clear
// closure's included); ErrUpgradePending for a table a writable open would
// clear; the ErrUpgradeBlocked refusal of steps this tag lacks, since the
// rows may be under a codec it cannot decode; else absent for a table the
// file does not store, which a read-only open never creates.
func (g *readGate) table(d *tableDef) (absent bool, err error) {
	if g.ce != nil && slices.ContainsFunc(g.ce.Differences, func(df Difference) bool {
		return df.Namespace == d.ns.id && (df.Table == "" || df.Table == d.id)
	}) {
		return false, g.ce.clone()
	}
	if g.cleared[d.id] {
		return false, fmt.Errorf("%w: table %q: a writable open of this build clears it", ErrUpgradePending, d.id)
	}
	if steps := g.blocked[d.id]; len(steps) > 0 {
		return false, g.s.blockedError(steps)
	}
	return slices.Contains(g.created, d), nil
}

// index answers ErrUpgradePending for a read through ix when the file
// holds none of its entries, or another revision's, until a writable open
// of this build builds it.
func (g *readGate) index(ix *indexDef) error {
	if g.building[ix] {
		return fmt.Errorf("%w: index %q of table %q: the file holds none of its entries until a writable open of this build builds it", ErrUpgradePending, ix.name, ix.table.id)
	}
	return nil
}

// counter answers ErrUpgradePending for a read of c's total when the file
// holds none, or another revision's, until a writable open of this build
// sums it.
func (g *readGate) counter(c *counterDef) error {
	if g.counting[c] {
		return fmt.Errorf("%w: counter %q of table %q: the file holds no total of this revision until a writable open of this build sums it", ErrUpgradePending, c.name, c.table.id)
	}
	return nil
}

// compareNamespace finds a declared namespace's own differences: its ID
// held by a stored table, and an unknown section of its stored manifest
// scoped to the namespace.
func (c *comparison) compareNamespace(ns *Namespace) {
	if holder, ok := c.tables[ns.id]; ok {
		c.findNamespace(ns, FindingReserved, literal("namespace ID "+ns.id+" (held by table "), tablePiece(holder.m.namespace, ns.id),
			literal(" of namespace "), namespacePiece(holder.m.namespace), literal(")"))
	}
	if m := c.ns[ns.id]; m != nil {
		for _, name := range unknownSections(m, "") {
			c.findNamespace(ns, FindingFeature, literal("section "), sectionPiece(name))
		}
	}
}

// newTable checks a declared table the file does not store against the
// prefix map and its stored namespace's unknown sections.
func (c *comparison) newTable(d *tableDef) {
	for _, st := range c.tables {
		if st.entry.prefix == d.prefix {
			c.find(d, FindingReserved, literal(fmt.Sprintf("prefix %d (held by table ", d.prefix)), tablePiece(st.m.namespace, st.entry.id), literal(")"))
		}
	}
	if m := c.ns[d.ns.id]; m != nil {
		c.features(d, m)
	}
}

// compareTable compares a declared table with its namespace's stored
// entry.
func (c *comparison) compareTable(d *tableDef, st storedTable) error {
	e := st.entry
	if e.prefix != d.prefix {
		c.find(d, FindingReserved, literal(fmt.Sprintf("prefix %d (stored prefix %d)", d.prefix, e.prefix)))
	}
	c.features(d, st.m)
	c.reservedMembers(d, e)
	if err := c.compareCodecs(d, st); err != nil {
		return err
	}
	c.structures(d, st)
	if st.rec.sealed && !d.sealed {
		if rows := c.tx.Bucket([]byte(d.ns.id)).Bucket([]byte(d.id)).Bucket(rowsBucket); rows != nil {
			if k, _ := rows.Cursor().First(); k != nil {
				c.find(d, FindingSealed, literal("Sealed"))
			}
		}
	}
	return nil
}

// structures compares d's indexes and counters with the stored ones. A
// non-unique index or a counter that differs is built or rebuilt by
// staging; a stored one the build no longer declares, and a unique index
// its tombstone removes, is dropped at the commit point; any other unique
// index that differs is a constraint.
func (c *comparison) structures(d *tableDef, st storedTable) {
	built := d.derived()
	for _, id := range st.entry.derived {
		c.storedStructure(d, id, built)
	}
	for _, id := range built {
		c.declaredStructure(d, st, id)
	}
}

// storedStructure takes a stored structure of d that differs from the
// build: one whose storage the build declares again (an index of either
// kind at its bucket, a counter at its total) is replaced by the declared
// side's build or refused there.
func (c *comparison) storedStructure(d *tableDef, id derivedID, built []derivedID) {
	switch {
	case slices.Contains(built, id):
	case id.kind == 'u' && !removes(d, RemoveIndex, id.name, id.revision):
		c.constraint(d, FindingConstraint, d.derivedPiece(id))
	case !d.storesAt(id):
		c.dropped = append(c.dropped, droppedStructure{d: d, id: id})
	}
}

// storesAt reports whether d declares a structure stored where id is: an
// index of either kind named id's index, whose bucket is i:<name>, or a
// counter named id's counter.
func (d *tableDef) storesAt(id derivedID) bool {
	if id.kind == 'c' {
		return slices.ContainsFunc(d.counters, func(ct *counterDef) bool { return ct.name == id.name })
	}
	return slices.ContainsFunc(d.indexes, func(ix *indexDef) bool { return ix.name == id.name })
}

func (c *comparison) declaredStructure(d *tableDef, st storedTable, id derivedID) {
	switch {
	case slices.Contains(st.entry.derived, id) && id.kind != 'u':
	case id.kind == 'i':
		c.builds = append(c.builds, d.indexes[slices.IndexFunc(d.indexes, func(ix *indexDef) bool { return ix.name == id.name })])
	case id.kind == 'c':
		c.counts = append(c.counts, d.counters[slices.IndexFunc(d.counters, func(ct *counterDef) bool { return ct.name == id.name })])
	case holds(st.entry.reservations, removalRecord(RemoveIndex, id.name, id.revision)):
		c.constraint(d, FindingReserved, d.derivedPiece(id))
	case slices.Contains(st.entry.derived, id):
	case st.m.clearable && d.ns.clearable:
		c.clearTrigger(d, newFinding(FindingConstraint, d.derivedPiece(id)))
	default:
		c.block(d, stepUniqueBuild, new(d.derivedPiece(id)))
	}
}

func (c *comparison) cascades() {
	declared := c.declaredCascadeKeys()
	stored := map[string]bool{}
	for _, ns := range slices.Sorted(maps.Keys(c.ns)) {
		for _, id := range c.ns[ns].cascades {
			stored[cascadeKey(ns, id)] = true
			if !declared[cascadeKey(ns, id)] {
				c.storedCascadeDiffers(ns, id)
			}
		}
	}
	c.declaredCascades(stored)
}

// Cascade keys omit the child's namespace. Both ends must resolve through
// decl for equal bytes to match a stored edge.
func (c *comparison) declaredCascadeKeys() map[string]bool {
	out := map[string]bool{}
	for _, d := range c.s.tables {
		for _, cs := range d.cascades {
			if c.decl[d.id] == d && c.decl[cs.child.id] == cs.child {
				out[cascadeKey(d.ns.id, cs.identity())] = true
			}
		}
	}
	return out
}

// cascadeKey keys the cascade identity id within the namespace ns that
// holds its parent.
func cascadeKey(ns string, id []byte) string {
	return string(append(appendString(nil, ns), id...))
}

// declaredCascades checks each declared cascade: one a reservation of its
// parent's namespace names is a reserved constraint, and one stored does
// not hold is recorded at the commit point. Into a stored child clearable
// on both sides, either is a clear trigger on the child alone.
func (c *comparison) declaredCascades(stored map[string]bool) {
	for _, d := range c.s.tables {
		for _, cs := range d.cascades {
			c.declaredCascade(d, cs, stored)
		}
	}
}

// declaredCascade is declaredCascades' check of d's cascade cs.
func (c *comparison) declaredCascade(d *tableDef, cs *cascadeDef, stored map[string]bool) {
	if m := c.ns[d.ns.id]; m != nil && holds(m.cascadeReservations, cascadeReservation(cs)) {
		decl := d.cascadePiece(cs)
		if c.clearableBoth(cs.child) {
			c.clearTrigger(cs.child, newFinding(FindingReserved, decl))
		} else {
			c.constraint(d, FindingReserved, decl)
		}
	}
	if !stored[cascadeKey(d.ns.id, cs.identity())] && c.clearableBoth(cs.child) {
		c.clearTrigger(cs.child, newFinding(FindingConstraint, d.cascadePiece(cs)))
	}
}

// storedCascadeDiffers takes the cascade id of namespace ns that the build
// does not declare at its place: a constraint at each end the build
// declares, and a differing edge for the clear closures. A parent Removal
// that applies drops both, removing the cascade at the commit point.
func (c *comparison) storedCascadeDiffers(ns string, id []byte) {
	r := byteReader{b: id}
	name, parent, child := r.str(), r.str(), r.str()
	r.bytes()
	r.byte1()
	revision := r.str()
	if d := c.s.tableOf(ns, parent); d != nil && removes(d, RemoveCascade, name, revision) {
		c.removed[string(id)] = true
		return
	}
	c.differing = append(c.differing, [2]string{parent, child})
	p := piece{kind: pieceCascade, ns: ns, table: string(id), name: name, revision: revision}
	for _, d := range []*tableDef{c.s.tableOf(ns, parent), c.decl[child]} {
		if d != nil {
			c.constraint(d, FindingConstraint, p)
		}
	}
}

// constraint is a constraint difference at d: a clear trigger on a table
// clearable on both sides, else the finding r.
func (c *comparison) constraint(d *tableDef, r FindingReason, decl ...piece) {
	st, ok := c.storedAt(d)
	if ok && st.m.clearable && d.ns.clearable {
		c.clearTrigger(d, newFinding(r, decl...))
		return
	}
	c.find(d, r, decl...)
	if ok {
		c.keptSide(d, st.m)
	}
}

// clearableBoth reports whether the file stores d in its namespace and
// that namespace is clearable in both the stored and the declared kind.
func (c *comparison) clearableBoth(d *tableDef) bool {
	st, ok := c.storedAt(d)
	return ok && st.m.clearable && d.ns.clearable
}

// removes reports whether d carries a tombstone of kind, name and
// revision.
func removes(d *tableDef, kind RemovalKind, name, revision string) bool {
	return slices.Contains(d.removals, Removal{Kind: kind, Name: name, Revision: revision})
}

// holds reports whether records holds rec.
func holds(records [][]byte, rec []byte) bool {
	return slices.ContainsFunc(records, func(r []byte) bool { return bytes.Equal(r, rec) })
}

// features refuses each unknown section of m with an entry scoped to d.
func (c *comparison) features(d *tableDef, m *manifest) {
	for _, name := range unknownSections(m, d.id) {
		c.find(d, FindingFeature, literal("section "), sectionPiece(name))
	}
}

// unknownSections answers the name of each of m's unknown sections that
// holds an entry scoped to scope.
func unknownSections(m *manifest, scope string) []string {
	var out []string
	for _, s := range m.others {
		entries, _ := splitEntries(s.body)
		if slices.ContainsFunc(entries, func(e scopedEntry) bool { return e.scope == scope }) {
			out = append(out, s.name)
		}
	}
	return out
}

// compareCodecs compares the codecs, then the descriptor format, kinds and
// members, stopping at the first that differs.
func (c *comparison) compareCodecs(d *tableDef, st storedTable) error {
	e := st.entry
	var codecs []finding
	if e.keyFormat != d.keyFormat || e.keyRevision != d.keyRevision {
		codecs = append(codecs, newFinding(FindingCodec, d.codecPiece('k', e.keyFormat, e.keyRevision)))
	}
	if e.valueFormat != d.valueFormat || e.valueRevision != d.valueRevision {
		codecs = append(codecs, newFinding(FindingCodec, d.codecPiece('v', e.valueFormat, e.valueRevision)))
	}
	if len(codecs) > 0 {
		c.trigger(d, st.m, codecs...)
		return nil
	}
	superseded, known := knownFormats[e.descFormat]
	if !known {
		c.trigger(d, st.m, newFinding(FindingDescriptorFormat, formatPiece(e.descFormat)))
		return nil
	}
	stored, ok := decodeD1(e.desc)
	if !ok {
		return c.s.manifestFault(d.ns.id, d.id)
	}
	built, _ := decodeD1([]byte(d.desc.bytes))
	if kinds := kindDifferences(d, stored, built); len(kinds) > 0 {
		c.trigger(d, st.m, kinds...)
		return nil
	}
	if d.built != nil && (superseded || !slices.EqualFunc(stored, built, func(a, b member) bool { return a.path == b.path })) {
		return c.decodePass(d, st, stored)
	}
	return nil
}

// trigger is a clear trigger: a candidate when the namespace is clearable
// in both kinds, else the kept column's findings, with the side that keeps
// it when only one does.
func (c *comparison) trigger(d *tableDef, m *manifest, fs ...finding) {
	for _, f := range fs {
		if m.clearable && d.ns.clearable {
			c.clearTrigger(d, f)
		} else {
			c.findAt(d, f)
		}
	}
	if !m.clearable || !d.ns.clearable {
		c.keptSide(d, m)
	}
}

// keptSide finds clear-blocked at d, stored in the manifest m, naming the
// side that keeps its namespace, when only one side does. Stored as kept
// names the release to pass through first.
func (c *comparison) keptSide(d *tableDef, m *manifest) {
	switch {
	case !m.clearable && d.ns.clearable:
		c.find(d, FindingClearBlocked, literal("stored as kept: open this file once with a release that declares the namespace clearable with the stored codecs, then this release"))
	case m.clearable && !d.ns.clearable:
		c.find(d, FindingClearBlocked, literal("declared kept"))
	}
}

// reservedMembers refuses over member reservations: a declared member
// at or below a path the file reserves under the build's value codec
// revision refuses, names folded as encoding/json folds them.
func (c *comparison) reservedMembers(d *tableDef, e *tableEntry) {
	members, _ := decodeD1([]byte(d.desc.bytes))
	for _, dr := range storedDrops(e) {
		reserved, revision := dr.Path.segments(), dr.Revision
		if revision != d.valueRevision {
			continue
		}
		for _, m := range members {
			segs := m.path.segments()
			if len(segs) >= len(reserved) && slices.EqualFunc(segs[:len(reserved)], reserved, func(a, b string) bool { return sameSegment(a, b, true) }) {
				at := Path{segs: joinSegments(segs[:len(reserved)])}
				decl := "member " + at.String() + " (reserved under revision " + revision + ")"
				if c.clearableBoth(d) {
					decl += ": change the value revision of " + d.id + " in this release, or declare the member under a new path"
				}
				c.find(d, FindingReserved, declaredPiece(decl, string(appendString(appendString(nil, dr.Path.segs), at.segs)), revision))
			}
		}
	}
}

func joinSegments(segs []string) string {
	var b []byte
	for _, s := range segs {
		b = append(binary.AppendUvarint(b, uint64(len(s))), s...)
	}
	return string(b)
}

// kindDifferences answers a member-kind finding of d for every member
// both descriptors carry whose kind differs, an emission change counted
// when the omitted value can decode to something other than what was
// written.
func kindDifferences(d *tableDef, stored, built []member) []finding {
	var out []finding
	for _, a := range stored {
		i := slices.IndexFunc(built, func(b member) bool { return b.path == a.path })
		if i < 0 {
			continue
		}
		b := built[i]
		differs := a.kind != b.kind || a.fixed != b.fixed || a.length != b.length || a.key != b.key
		if a.omitEmpty != b.omitEmpty || a.omitZero != b.omitZero {
			differs = differs || slices.Contains([]string{"?array", "?map", "?bytes", "?raw"}, a.kind) ||
				a.omitZero == omitIsZero || b.omitZero == omitIsZero
		}
		if differs {
			out = append(out, newFinding(FindingMemberKind, memberPiece(d.ns.id, d.id, a.path, "")))
		}
	}
	return out
}

// decodeD1 reads d1's encoding (newDescriptor's), every path strictly
// ascending; ok is false for bytes that do not split.
func decodeD1(b []byte) ([]member, bool) {
	r := byteReader{b: b}
	n := r.count()
	out := make([]member, 0, n)
	for range n {
		segs := r.bytes()
		m := member{kind: r.str(), fixed: r.flag()}
		length := r.uvarint()
		m.key, m.omitEmpty, m.omitZero = r.str(), r.flag(), r.byte1()
		if r.bad || !validDescriptorPath(segs) || length > math.MaxInt32 || m.omitZero > omitIsZero {
			return nil, false
		}
		m.path, m.length = Path{segs: string(segs)}, int(length)
		if len(out) > 0 && slices.Compare(out[len(out)-1].path.segments(), m.path.segments()) >= 0 {
			return nil, false
		}
		if s := m.path.segments(); len(s) > 0 && s[len(s)-1][0] == segCycle && m != (member{path: m.path}) {
			return nil, false // a cycle marker carries no member fields
		}
		out = append(out, m)
	}
	return out, r.end()
}

// validDescriptorPath reports whether segs split into a descriptor's
// segments: a name, an element, a map value or, last, a cycle level.
func validDescriptorPath(segs []byte) bool {
	r := byteReader{b: segs}
	cycled := false
	for len(r.b) > 0 {
		seg := r.bytes()
		if r.bad || len(seg) == 0 || cycled {
			return false
		}
		cycled = seg[0] == segCycle
		switch seg[0] {
		case segName:
		case segElem, segMap:
			if len(seg) > 1 {
				return false
			}
		case segCycle:
			level := byteReader{b: seg[1:]}
			level.uvarint()
			if !level.end() {
				return false
			}
		default:
			return false
		}
	}
	return !r.bad
}

func (c *comparison) find(d *tableDef, r FindingReason, decl ...piece) {
	c.findAt(d, newFinding(r, decl...))
}

func (c *comparison) findAt(d *tableDef, f finding) {
	c.add(Difference{Namespace: d.ns.id, Table: d.id, Name: d.name}, f)
}

func (c *comparison) findNamespace(ns *Namespace, r FindingReason, decl ...piece) {
	c.add(Difference{Namespace: ns.id}, newFinding(r, decl...))
}

// add records f on the difference whose namespace and table are at's,
// made from at when it is the first.
func (c *comparison) add(at Difference, f finding) {
	key := [2]string{at.Namespace, at.Table}
	td := c.diffs[key]
	if td == nil {
		td = &difference{at: at}
		c.diffs[key] = td
	}
	td.findings = appendFinding(td.findings, f)
}

// refusal answers the *ContractError over every finding, else the
// ErrUpgradeBlocked refusal of every step the tag lacks, else nil.
func (c *comparison) refusal() error {
	if ce := c.contractError(); ce != nil {
		return ce
	}
	if len(c.blocked) > 0 {
		return c.s.blockedError(c.blocked)
	}
	return nil
}

// contractError is the *ContractError over every finding, nil when there
// is none.
func (c *comparison) contractError() *ContractError {
	if len(c.diffs) > 0 {
		ce := &ContractError{}
		for _, td := range c.diffs {
			slices.SortFunc(td.findings, compareFindings)
			df := td.at
			df.Findings = c.renderer().publishAll(td.findings)
			ce.Differences = append(ce.Differences, df)
		}
		slices.SortFunc(ce.Differences, func(a, b Difference) int {
			return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Table, b.Table))
		})
		return ce
	}
	return nil
}

// plan builds each declared namespace's manifest, after refusing a table
// staging would read whose rows bucket is missing: the build's tables at
// their stored generations, or the raised one for created, each stored
// reservation kept beside the build's, and every unknown table and
// section carried as stored. A manifest that differs from the stored one
// only by the format of descriptors this build reads as stored is not
// written.
func (c *comparison) plan(created []*tableDef) (*plan, error) {
	if err := c.sourcesMissing(); err != nil {
		return nil, err
	}
	p := &plan{manifests: map[string][]byte{}, created: created, staged: stagedTables(c.builds, c.counts), dropped: c.dropped, damaged: c.damaged, sealed: c.undeclaredSealed(), cleared: c.cleared}
	generations := map[string]uint64{}
	if len(created) > 0 || len(c.cleared) > 0 {
		g := binary.BigEndian.Uint64(c.tx.Bucket(libraryBucket).Get(generationKeyName))
		if g == math.MaxUint64 {
			return nil, fmt.Errorf("%w: the file generation counter", ErrSequenceExhausted)
		}
		p.generation = g + 1
		for _, d := range created {
			generations[d.id] = p.generation
		}
	}
	rules := c.carryRules()
	for id, st := range c.tables {
		generations[id] = st.rec.generation
		if rules.cleared[id] != nil {
			generations[id] = p.generation
		}
	}
	p.silentOff = c.silentOff()
	for _, ns := range c.s.namespaces {
		m := c.s.manifestOf(ns, generations)
		stored := c.ns[ns.id]
		if stored == nil {
			p.newNamespaces = append(p.newNamespaces, ns)
			p.manifests[ns.id], _ = m.encode()
			continue
		}
		m.carry(stored, rules)
		was, _ := stored.encode()
		if same, _ := m.withStoredFormats(stored).encode(); !bytes.Equal(same, was) {
			p.manifests[ns.id], _ = m.encode()
		}
	}
	return p, nil
}

// sourcesMissing answers the *CorruptError CorruptMissing of the first
// table staging would read whose rows bucket is missing.
func (c *comparison) sourcesMissing() error {
	for _, t := range stagedTables(c.builds, c.counts) {
		if tableBucket(c.tx, t.d).Bucket(rowsBucket) == nil {
			return &CorruptError{Namespace: t.d.ns.name, Table: t.d.name, What: CorruptMissing}
		}
	}
	return nil
}

// silentOff reports whether the build declares a stored Silent table
// without Silent.
func (c *comparison) silentOff() bool {
	return slices.ContainsFunc(c.s.tables, func(d *tableDef) bool {
		st, ok := c.storedAt(d)
		return ok && st.rec.silent && !d.silent
	})
}

// carryRules answers the comparison's carryRules: its removed cascades,
// its cleared tables and the cascade reservations their declared
// cascades redeclare.
func (c *comparison) carryRules() carryRules {
	rules := carryRules{removed: c.removed, cleared: map[string]*tableDef{}, redeclared: map[string]bool{}}
	for _, ct := range c.cleared {
		rules.cleared[ct.d.id] = ct.d
	}
	for _, d := range c.s.tables {
		for _, cs := range d.cascades {
			if rules.cleared[cs.child.id] != nil {
				rules.redeclared[string(cascadeReservation(cs))] = true
			}
		}
	}
	return rules
}

// carryRules is what a plan's manifests leave out of the stored ones: the
// stored cascades a tombstone removes and the cascade reservations a
// clear's recorded cascade redeclares, by bytes, and the cleared tables
// by ID.
type carryRules struct {
	removed    map[string]bool
	redeclared map[string]bool
	cleared    map[string]*tableDef
}

// carry adds what stored holds and m does not declare: its unknown
// sections, its unknown tables' entries and records, the cascades between
// them except those removed and those with a cleared endpoint, and its
// reservations, a cleared table's by clearedEntry's rule. The comparison
// has refused every other stored cascade the build does not declare.
func (m *manifest) carry(stored *manifest, rules carryRules) {
	m.others = stored.others
	kept := slices.DeleteFunc(slices.Clone(stored.cascades), func(id []byte) bool {
		parent, child := cascadeEnds(id)
		return rules.removed[string(id)] || rules.cleared[parent] != nil || rules.cleared[child] != nil
	})
	m.cascades = unionRecords(m.cascades, kept)
	m.cascadeReservations = unionRecords(m.cascadeReservations, slices.DeleteFunc(slices.Clone(stored.cascadeReservations), func(rec []byte) bool {
		return rules.redeclared[string(rec)]
	}))
	for i := range stored.tables {
		e := stored.tables[i]
		j := slices.IndexFunc(m.tables, func(t tableEntry) bool { return t.id == e.id })
		switch {
		case j >= 0 && rules.cleared[e.id] != nil:
			clearedEntry(&m.tables[j], &e, rules.cleared[e.id])
			continue
		case j >= 0:
			m.tables[j].reservations = unionRecords(m.tables[j].reservations, e.reservations)
			continue
		}
		m.tables = append(m.tables, e)
		m.records = append(m.records, stored.records[i])
	}
	slices.SortFunc(m.tables, func(a, b tableEntry) int { return strings.Compare(a.id, b.id) })
	slices.SortFunc(m.records, func(a, b tableRecord) int { return strings.Compare(a.id, b.id) })
}

// withStoredFormats answers m with each table whose descriptor bytes
// equal its stored ones, in a format this build reads and does not mark
// superseded, at that stored format.
func (m *manifest) withStoredFormats(stored *manifest) *manifest {
	k := *m
	k.tables = slices.Clone(m.tables)
	for i := range k.tables {
		t := &k.tables[i]
		j := slices.IndexFunc(stored.tables, func(e tableEntry) bool { return e.id == t.id })
		if j < 0 {
			continue
		}
		e := &stored.tables[j]
		if superseded, known := knownFormats[e.descFormat]; known && !superseded && bytes.Equal(e.desc, t.desc) {
			t.descFormat = e.descFormat
		}
	}
	return &k
}

// unionRecords answers the sorted union of two sorted record lists.
func unionRecords(a, b [][]byte) [][]byte {
	out := slices.Concat(a, b)
	slices.SortFunc(out, bytes.Compare)
	return slices.CompactFunc(out, bytes.Equal)
}

// commitPointStatsHook, set only by tests, sees the engine statistics of
// each commit point that commits.
var commitPointStatsHook func(bbolt.TxStats)

// commitPoint applies p in one library write transaction, which ctx stops
// before its commit; a plan that changes nothing writes nothing, and ctx
// ended by then still stops the open before its admission.
func commitPoint(ctx context.Context, u *upgrading, p *plan) error {
	if p.empty() {
		return ctx.Err()
	}
	var committed *physical
	err := u.tx(ctx, seam.StepCommit, 0, func(ph *physical) error {
		committed = ph
		ph.writes++
		return p.write(ph)
	})
	if err == nil && commitPointStatsHook != nil {
		commitPointStatsHook(committed.tx.Stats())
	}
	return err
}

// write is the commit point's transaction: moves out and in first, before
// any write into a moved bucket, then creations, totals, records and the
// clean-up, every move under the one attempt staging or this transaction
// took.
func (p *plan) write(ph *physical) error {
	tx := ph.tx
	lib := tx.Bucket(libraryBucket)
	if err := p.takeAttempt(lib); err != nil {
		return err
	}
	seqs, err := p.moveCleared(tx)
	if err != nil {
		return err
	}
	if err := p.moveDropped(tx); err != nil {
		return err
	}
	if err := p.moveStaged(tx); err != nil {
		return err
	}
	for _, ns := range p.newNamespaces {
		if _, err := createBucket(tx, []byte(ns.id)); err != nil {
			return err
		}
	}
	for _, d := range p.created {
		if err := tableBuckets(tx.Bucket([]byte(d.ns.id)), d); err != nil {
			return err
		}
	}
	if err := p.recreateCleared(tx, seqs); err != nil {
		return err
	}
	if err := p.writeCounters(ph); err != nil {
		return err
	}
	if err := p.writeContract(lib); err != nil {
		return err
	}
	p.at = time.Now()
	if err := p.writeJournal(lib); err != nil {
		return err
	}
	if err := endAttempt(lib); err != nil {
		return err
	}
	if p.marks() {
		return ph.logMark()
	}
	return nil
}

// takeAttempt takes the attempt number the commit point's moves run under
// when staging took none and a clear or a dropped index moves a bucket
// into the retired area.
func (p *plan) takeAttempt(lib *bbolt.Bucket) error {
	retires := len(p.cleared) > 0 || slices.ContainsFunc(p.dropped, func(ds droppedStructure) bool { return ds.id.kind != 'c' })
	if p.attempt != 0 || !retires {
		return nil
	}
	a, err := nextAttempt(lib)
	if err != nil {
		return err
	}
	p.attempt = a
	return nil
}

// writeContract writes the raised generation and each changed manifest of
// p into lib.
func (p *plan) writeContract(lib *bbolt.Bucket) error {
	if p.generation != 0 {
		if err := lib.Put(generationKeyName, binary.BigEndian.AppendUint64(nil, p.generation)); err != nil {
			return engineFault("write the generation record", err)
		}
	}
	manifests := lib.Bucket(manifestBucket)
	for _, id := range slices.Sorted(maps.Keys(p.manifests)) {
		if err := manifests.Put([]byte(id), p.manifests[id]); err != nil {
			return engineFault("write a manifest", err)
		}
	}
	return nil
}
