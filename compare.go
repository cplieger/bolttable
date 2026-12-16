package bolttable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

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

// plan is what the comparison leaves the commit point: each declared
// namespace's manifest when it differs from the stored one, and the
// tables and namespaces to create at generation.
type plan struct {
	// at is the At of the commit point's clears, and attempt the attempt
	// it took; both zero when it cleared nothing.
	at time.Time

	manifests     map[string][]byte
	created       []*tableDef
	newNamespaces []*Namespace
	damaged       []DamagedRows // the rows the decode pass skipped, by table
	sealed        []sealedTable // the stored Sealed tables the build does not declare
	cleared       []clearedTable
	generation    uint64 // the raised file generation; 0 when nothing is created or cleared
	attempt       uint64
	silentOff     bool // a stored Silent table is declared without it
}

func (p *plan) empty() bool {
	return len(p.manifests) == 0 && len(p.created) == 0 && len(p.cleared) == 0
}

// marks reports whether the commit point logs the one reserved mark: it
// removes rows or turns a table's Silent off.
func (p *plan) marks() bool { return len(p.cleared) > 0 || p.silentOff }

// comparison is one open's run of the rules over the planning read.
type comparison struct {
	tx      *bbolt.Tx
	s       *Schema
	ns      map[string]*manifest
	tables  map[string]storedTable
	diffs   map[[2]string]*Difference // by namespace and table ID
	removed map[string]bool           // the stored cascades a tombstone removes, by identity
	blocked []blockedStep
	damaged []DamagedRows

	candidates map[string]*clearCandidate // by table ID
	differing  [][2]string                // the parent and child of each stored cascade the build lacks or declares otherwise
	cleared    []clearedTable             // the tables of every closure that clears
}

// sealedTable is a stored Sealed table the build does not declare.
type sealedTable struct {
	ns, id, name string // its namespace ID, table ID and qualified name
}

// undeclaredSealed answers the stored Sealed tables s does not declare,
// by qualified name.
func (c *comparison) undeclaredSealed() []sealedTable {
	declared := map[string]bool{}
	for _, d := range c.s.tables {
		declared[d.id] = true
	}
	var out []sealedTable
	for id, st := range c.tables {
		if st.rec.sealed && !declared[id] {
			out = append(out, sealedTable{ns: st.m.namespace, id: id, name: qualified(st.m.name, st.rec.name)})
		}
	}
	slices.SortFunc(out, func(a, b sealedTable) int { return strings.Compare(a.name, b.name) })
	return out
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
			c.find(d, FindingReserved, fmt.Sprintf("table ID %s (held by namespace %s)", d.id, c.s.namespaceID(st.m.namespace)))
		case c.ns[d.id] != nil:
			c.find(d, FindingReserved, fmt.Sprintf("table ID %s (held by namespace %s)", d.id, d.id))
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
		tx: tx, s: s, ns: map[string]*manifest{}, tables: map[string]storedTable{},
		diffs: map[[2]string]*Difference{}, removed: map[string]bool{}, candidates: map[string]*clearCandidate{},
	}
	for _, m := range stored {
		c.ns[m.namespace] = m
		for i := range m.tables {
			c.tables[m.tables[i].id] = storedTable{m: m, entry: &m.tables[i], rec: &m.records[i]}
		}
	}
	return c
}

// readOnlyRefusals is a read-only open's answer for each declared table,
// decided in tx, first match wins: the open's *ContractError for a
// difference in the table or its namespace (a blocked clear closure's
// included); ErrUpgradePending for a table a writable open would clear;
// the ErrUpgradeBlocked refusal of steps this tag lacks, since the rows
// may be under a codec it cannot decode; else absent for a table the file
// does not store, which a read-only open never creates.
func readOnlyRefusals(tx *bbolt.Tx, s *Schema, stored []*manifest) (func(d *tableDef) (absent bool, err error), error) {
	c, created, err := runComparison(tx, s, stored)
	if err != nil {
		return nil, err
	}
	ce := c.contractError()
	blocked := map[string][]blockedStep{}
	for _, b := range c.blocked {
		blocked[b.table] = append(blocked[b.table], b)
	}
	cleared := map[string]bool{}
	for _, ct := range c.cleared {
		cleared[ct.d.id] = true
	}
	return func(d *tableDef) (bool, error) {
		if ce != nil && slices.ContainsFunc(ce.Differences, func(df Difference) bool {
			return df.Namespace == d.ns.id && (df.Table == "" || df.Table == d.id)
		}) {
			return false, ce.clone()
		}
		if cleared[d.id] {
			return false, fmt.Errorf("%w: table %q: a writable open of this build clears it", ErrUpgradePending, d.id)
		}
		if steps := blocked[d.id]; len(steps) > 0 {
			return false, blockedError(steps)
		}
		return slices.Contains(created, d), nil
	}, nil
}

// compareNamespace finds a declared namespace's own differences: its ID
// held by a stored table, and an unknown section of its stored manifest
// scoped to the namespace.
func (c *comparison) compareNamespace(ns *Namespace) {
	if holder, ok := c.tables[ns.id]; ok {
		c.findNamespace(ns, FindingReserved, fmt.Sprintf("namespace ID %s (held by table %s of namespace %s)", ns.id, ns.id, c.s.namespaceID(holder.m.namespace)))
	}
	if m := c.ns[ns.id]; m != nil && unknownSection(m, "") {
		c.findNamespace(ns, FindingFeature, unknownSectionDeclaration)
	}
}

// newTable checks a declared table the file does not store against the
// prefix map and its stored namespace's unknown sections.
func (c *comparison) newTable(d *tableDef) {
	for _, st := range c.tables {
		if st.entry.prefix == d.prefix {
			c.find(d, FindingReserved, fmt.Sprintf("prefix %d (held by table %s)", d.prefix, c.s.tableID(st.entry.id)))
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
		c.find(d, FindingReserved, fmt.Sprintf("prefix %d (stored prefix %d)", d.prefix, e.prefix))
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
				c.find(d, FindingSealed, "Sealed")
			}
		}
	}
	return nil
}

// structures compares d's indexes and counters with the stored ones. A
// non-unique index or counter that differs needs the rebuild, and a
// unique index is a constraint.
func (c *comparison) structures(d *tableDef, st storedTable) {
	built := d.derived()
	for _, id := range st.entry.derived {
		switch {
		case slices.Contains(built, id):
		case id.kind != 'u':
			c.block(d, stepRebuild, id.declaration(d))
		case removes(d, RemoveIndex, id.name, id.revision):
			c.block(d, stepRemoval, id.declaration(d))
		default:
			c.constraint(d, FindingConstraint, id.declaration(d))
		}
	}
	for _, id := range built {
		switch {
		case id.kind != 'u' && !slices.Contains(st.entry.derived, id):
			c.block(d, stepRebuild, id.declaration(d))
		case id.kind != 'u':
		case holds(st.entry.reservations, removalRecord(RemoveIndex, id.name, id.revision)):
			c.constraint(d, FindingReserved, "unique index "+id.name+" (reserved under revision "+id.revision+")")
		case slices.Contains(st.entry.derived, id):
		case st.m.clearable && d.ns.clearable:
			c.clearTrigger(d, Finding{Reason: FindingConstraint, Declaration: id.declaration(d)})
		default:
			c.block(d, stepUniqueBuild, id.declaration(d))
		}
	}
}

// cascades compares the declared cascades with the stored ones. A stored
// cascade the build does not declare at the same identity differs at each
// endpoint the build declares; one between two undeclared tables is
// carried as stored.
func (c *comparison) cascades() {
	defs := map[string]*tableDef{}
	declared := map[string]bool{}
	for _, d := range c.s.tables {
		defs[d.id] = d
		for _, cs := range d.cascades {
			declared[string(cs.identity())] = true
		}
	}
	stored := map[string]bool{}
	for _, ns := range slices.Sorted(maps.Keys(c.ns)) {
		for _, id := range c.ns[ns].cascades {
			stored[string(id)] = true
			if !declared[string(id)] {
				c.storedCascadeDiffers(id, defs)
			}
		}
	}
	c.declaredCascades(stored)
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
		decl := "cascade " + cs.name + " (reserved under revision " + cs.revision + ")"
		if c.clearableBoth(cs.child) {
			c.clearTrigger(cs.child, Finding{Reason: FindingReserved, Declaration: decl})
		} else {
			c.constraint(d, FindingReserved, decl)
		}
	}
	if !stored[string(cs.identity())] && c.clearableBoth(cs.child) {
		c.clearTrigger(cs.child, Finding{Reason: FindingConstraint, Declaration: "cascade " + cs.name + " (revision " + cs.revision + ")"})
	}
}

// storedCascadeDiffers checks each declared endpoint of the stored cascade
// id, which the build does not declare at that identity: removed at the
// commit point when a tombstone on its parent applies, else a constraint
// difference.
func (c *comparison) storedCascadeDiffers(id []byte, defs map[string]*tableDef) {
	r := byteReader{b: id}
	name, parent, child := r.str(), r.str(), r.str()
	r.bytes()
	r.byte1()
	revision := r.str()
	if defs[parent] != nil && removes(defs[parent], RemoveCascade, name, revision) {
		c.removed[string(id)] = true
		return
	}
	c.differing = append(c.differing, [2]string{parent, child})
	var declared [][2]string
	if d := defs[parent]; d != nil {
		for _, cs := range d.cascades {
			declared = append(declared, [2]string{cs.name, cs.revision})
		}
		declared = append(declared, d.removalsOf(RemoveCascade)...)
	}
	name, revision = bound(name, revision, declared)
	for _, end := range []string{parent, child} {
		if d := defs[end]; d != nil {
			c.constraint(d, FindingConstraint, "cascade "+name+" (revision "+revision+")")
		}
	}
}

// constraint is a constraint difference at d: a clear trigger on a table
// clearable on both sides, else the finding r.
func (c *comparison) constraint(d *tableDef, r FindingReason, declaration string) {
	st, ok := c.tables[d.id]
	if ok && st.m.clearable && d.ns.clearable {
		c.clearTrigger(d, Finding{Reason: r, Declaration: declaration})
		return
	}
	c.find(d, r, declaration)
	if ok {
		c.keptSide(d)
	}
}

// clearableBoth reports whether d is stored and its namespace is
// clearable in both the stored and the declared kind.
func (c *comparison) clearableBoth(d *tableDef) bool {
	st, ok := c.tables[d.id]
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

// features refuses an unknown section of m with an entry scoped to d.
func (c *comparison) features(d *tableDef, m *manifest) {
	if unknownSection(m, d.id) {
		c.find(d, FindingFeature, unknownSectionDeclaration)
	}
}

// unknownSectionDeclaration is a FindingFeature's declaration: a section
// this build does not know is no declaration of the caller's, so its
// name stays unnamed.
const unknownSectionDeclaration = "section " + unnamed

// unknownSection reports whether one of m's unknown sections holds an
// entry scoped to scope.
func unknownSection(m *manifest, scope string) bool {
	return slices.ContainsFunc(m.others, func(s section) bool {
		entries, _ := splitEntries(s.body)
		return slices.ContainsFunc(entries, func(e scopedEntry) bool { return e.scope == scope })
	})
}

// compareCodecs compares the codecs, then the descriptor format, kinds and
// members, stopping at the first that differs.
func (c *comparison) compareCodecs(d *tableDef, st storedTable) error {
	e := st.entry
	var codecs []string
	if e.keyFormat != d.keyFormat || e.keyRevision != d.keyRevision {
		codecs = append(codecs, d.storedCodec("key", e.keyFormat, e.keyRevision))
	}
	if e.valueFormat != d.valueFormat || e.valueRevision != d.valueRevision {
		codecs = append(codecs, d.storedCodec("value", e.valueFormat, e.valueRevision))
	}
	if len(codecs) > 0 {
		c.trigger(d, st.m, FindingCodec, codecs...)
		return nil
	}
	superseded, known := knownFormats[e.descFormat]
	if !known {
		c.trigger(d, st.m, FindingDescriptorFormat, "descriptor format d"+strconv.Itoa(int(e.descFormat)))
		return nil
	}
	stored, ok := decodeD1(e.desc)
	if !ok {
		return c.s.manifestFault(d.ns.id, d.id)
	}
	built, _ := decodeD1([]byte(d.desc.bytes))
	if kinds := kindDifferences(stored, built); len(kinds) > 0 {
		c.trigger(d, st.m, FindingMemberKind, kinds...)
		return nil
	}
	if d.built != nil && (superseded || !slices.EqualFunc(stored, built, func(a, b member) bool { return a.path == b.path })) {
		return c.decodePass(d, st, stored)
	}
	return nil
}

// storedCodec names d's stored key or value codec, which: its format and
// revision as d declares them on that side, "[*]" where d declares
// another.
func (d *tableDef) storedCodec(which, format, revision string) string {
	declared := [2]string{d.valueFormat, d.valueRevision}
	if which == "key" {
		declared = [2]string{d.keyFormat, d.keyRevision}
	}
	format, revision = bound(format, revision, [][2]string{declared})
	return which + " codec " + format + " (revision " + revision + ")"
}

// bound names a stored name and revision as the declared pairs do: the
// name when a pair has it, the revision when that pair has it too, each
// "[*]" otherwise.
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

// trigger is a clear trigger: a candidate when the namespace is clearable
// in both kinds, else the kept column's findings, with the side that keeps
// it when only one does.
func (c *comparison) trigger(d *tableDef, m *manifest, r FindingReason, declarations ...string) {
	for _, decl := range declarations {
		if m.clearable && d.ns.clearable {
			c.clearTrigger(d, Finding{Reason: r, Declaration: decl})
		} else {
			c.find(d, r, decl)
		}
	}
	if !m.clearable || !d.ns.clearable {
		c.keptSide(d)
	}
}

// keptSide finds clear-blocked at the stored table d, naming the side that
// keeps its namespace, when only one side does. Stored as kept names the
// release to pass through first.
func (c *comparison) keptSide(d *tableDef) {
	st := c.tables[d.id]
	switch e := st.entry; {
	case !st.m.clearable && d.ns.clearable:
		c.find(d, FindingClearBlocked, "stored as kept: open this file once with a release that declares the namespace clearable with the stored codecs ("+
			d.storedCodec("key", e.keyFormat, e.keyRevision)+", "+d.storedCodec("value", e.valueFormat, e.valueRevision)+"), then this release")
	case st.m.clearable && !d.ns.clearable:
		c.find(d, FindingClearBlocked, "declared kept")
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
				c.find(d, FindingReserved, decl)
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

// kindDifferences answers the declaration of every member both
// descriptors carry whose kind differs, an emission change counted when
// the omitted value can decode to something other than what was written.
func kindDifferences(stored, built []member) []string {
	var out []string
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
			out = append(out, "member "+cmp.Or(a.path.String(), "(root)"))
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
		out = append(out, m)
	}
	return out, r.end()
}

// validDescriptorPath reports whether segs split into a descriptor's
// segments: a name, an element, a map value or a cycle level.
func validDescriptorPath(segs []byte) bool {
	r := byteReader{b: segs}
	for len(r.b) > 0 {
		seg := r.bytes()
		if r.bad || len(seg) == 0 {
			return false
		}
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

func (c *comparison) find(d *tableDef, r FindingReason, declaration string) {
	c.add(Difference{Namespace: d.ns.id, Table: d.id, Name: d.name}, Finding{Reason: r, Declaration: declaration})
}

func (c *comparison) findNamespace(ns *Namespace, r FindingReason, declaration string) {
	c.add(Difference{Namespace: ns.id}, Finding{Reason: r, Declaration: declaration})
}

// add records f on the difference whose namespace and table are at's,
// made from at when it is the first.
func (c *comparison) add(at Difference, f Finding) {
	key := [2]string{at.Namespace, at.Table}
	td := c.diffs[key]
	if td == nil {
		td = &at
		c.diffs[key] = td
	}
	if !slices.ContainsFunc(td.Findings, func(g Finding) bool { return g.Reason == f.Reason && g.Declaration == f.Declaration }) {
		td.Findings = append(td.Findings, f)
	}
}

// refusal answers the *ContractError over every finding, else the
// ErrUpgradeBlocked refusal of every step the tag lacks, else nil.
func (c *comparison) refusal() error {
	if ce := c.contractError(); ce != nil {
		return ce
	}
	if len(c.blocked) > 0 {
		return blockedError(c.blocked)
	}
	return nil
}

// contractError is the *ContractError over every finding, nil when there
// is none.
func (c *comparison) contractError() *ContractError {
	if len(c.diffs) > 0 {
		ce := &ContractError{}
		for _, td := range c.diffs {
			slices.SortFunc(td.Findings, func(a, b Finding) int {
				return cmp.Or(cmp.Compare(a.Reason, b.Reason), cmp.Compare(a.Declaration, b.Declaration))
			})
			ce.Differences = append(ce.Differences, *td)
		}
		slices.SortFunc(ce.Differences, func(a, b Difference) int {
			return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Table, b.Table))
		})
		return ce
	}
	return nil
}

// plan builds each declared namespace's manifest: the build's tables at
// their stored generations, or the raised one for created, each stored
// reservation kept beside the build's, and every unknown table and
// section carried as stored. A manifest that differs from the stored one
// only by the format of descriptors this build reads as stored is not
// written.
func (c *comparison) plan(created []*tableDef) (*plan, error) {
	p := &plan{manifests: map[string][]byte{}, created: created, damaged: c.damaged, sealed: c.undeclaredSealed(), cleared: c.cleared}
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

// silentOff reports whether the build declares a stored Silent table
// without Silent.
func (c *comparison) silentOff() bool {
	return slices.ContainsFunc(c.s.tables, func(d *tableDef) bool {
		st, ok := c.tables[d.id]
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

// commitPoint applies p in one library write transaction: the
// cleared tables' moves into the retired area, the created namespaces'
// and tables' buckets and the cleared tables' empty ones, the raised
// generation, each changed manifest replaced whole, the build record, the
// clears' journal entries and the one reserved mark. A plan that changes
// nothing writes nothing.
func commitPoint(h *handle, p *plan, build string) (err error) {
	if p.empty() {
		return nil
	}
	ph, err := h.beginWrite()
	if err != nil {
		return err
	}
	defer func() {
		ph.rollback()
		err = ph.answer(err)
	}()
	if err := p.write(ph, build); err != nil {
		return err
	}
	ph.writes++
	if err := h.commit(ph, true); err != nil {
		return err
	}
	if commitPointStatsHook != nil {
		commitPointStatsHook(ph.tx.Stats())
	}
	return nil
}

func (p *plan) write(ph *physical, build string) error {
	tx := ph.tx
	seqs, err := p.moveCleared(tx)
	if err != nil {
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
	lib := tx.Bucket(libraryBucket)
	if err := p.writeRecords(lib, build); err != nil {
		return err
	}
	p.at = time.Now()
	if err := p.writeJournal(lib); err != nil {
		return err
	}
	if p.marks() {
		return ph.logMark()
	}
	return nil
}

// writeRecords writes p's library records into lib: the raised
// generation, each changed manifest and the build record.
func (p *plan) writeRecords(lib *bbolt.Bucket, build string) error {
	if err := p.writeContract(lib); err != nil {
		return err
	}
	if err := lib.Put(buildKeyName, []byte(build)); err != nil {
		return engineFault("write the build record", err)
	}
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
