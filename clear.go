package bolttable

import (
	"cmp"
	"maps"
	"slices"
)

// clearOrder orders a candidate's findings, then compareFindings; the
// first finding gives the journal reason.
var clearOrder = []FindingReason{FindingCodec, FindingDescriptorFormat, FindingMemberKind, FindingConstraint, FindingReserved, FindingDescriptor}

// clearReasons maps a trigger's finding reason to its journal reason; a
// reserved constraint is a constraint trigger.
var clearReasons = map[FindingReason]ClearReason{
	FindingCodec: ClearCodec, FindingDescriptorFormat: ClearDescriptorFormat, FindingMemberKind: ClearMemberKind,
	FindingConstraint: ClearConstraint, FindingReserved: ClearConstraint, FindingDescriptor: ClearDescriptor,
}

// blockingReasons are the findings a clear does not resolve, so a closure
// member holding one blocks its closure.
var blockingReasons = []FindingReason{FindingFeature, FindingReserved, FindingCallback, FindingClearBlocked}

// clearCandidate is a declared table clearable on both sides with its
// clear triggers' findings.
type clearCandidate struct {
	d        *tableDef
	findings []finding
}

// reason is the candidate's journal reason.
func (cc *clearCandidate) reason() ClearReason {
	return clearReasons[cc.findings[0].reason]
}

// clearedTable is a table the commit point clears, with its journal
// entry's reason, cause and findings.
type clearedTable struct {
	d        *tableDef
	reason   ClearReason
	cause    string
	findings []finding
}

// clearTrigger records f as a clear trigger of d, which is stored and
// clearable on both sides.
func (c *comparison) clearTrigger(d *tableDef, f finding) {
	cc := c.candidates[d.id]
	if cc == nil {
		cc = &clearCandidate{d: d}
		c.candidates[d.id] = cc
	}
	cc.findings = appendFinding(cc.findings, f)
	slices.SortFunc(cc.findings, func(a, b finding) int {
		return cmp.Or(cmp.Compare(slices.Index(clearOrder, a.reason), slices.Index(clearOrder, b.reason)), compareFindings(a, b))
	})
}

// closures computes each candidate's clear closure, merges those that
// share a table, and either clears a merged closure whole or, when a
// member blocks, gives each of its candidates its triggers as findings
// and one clear-blocked finding per block. Every block is decided before
// any refusal adds its findings.
func (c *comparison) closures() {
	ids := slices.Sorted(maps.Keys(c.candidates))
	var merged [][]string // each merged closure's members, the candidates first in ID order
	for _, id := range ids {
		cl := c.closure(id)
		i := slices.IndexFunc(merged, func(m []string) bool {
			return slices.ContainsFunc(cl, func(t string) bool { return slices.Contains(m, t) })
		})
		for i >= 0 {
			cl = slices.Concat(merged[i], slices.DeleteFunc(cl, func(t string) bool { return slices.Contains(merged[i], t) }))
			merged = slices.Delete(merged, i, i+1)
			i = slices.IndexFunc(merged, func(m []string) bool {
				return slices.ContainsFunc(cl, func(t string) bool { return slices.Contains(m, t) })
			})
		}
		merged = append(merged, cl)
	}
	blocks := make([][]finding, len(merged))
	for i, members := range merged {
		for _, id := range slices.Sorted(slices.Values(members)) {
			if why := c.blocks(id); why != "" {
				blocks[i] = append(blocks[i], newFinding(FindingClearBlocked, literal("table "), tablePiece(c.namespaceOf(id), id), literal(": "+why)))
			}
		}
	}
	for i, members := range merged {
		if len(blocks[i]) > 0 {
			c.refuseClosure(members, blocks[i])
		} else {
			c.clearClosure(members)
		}
	}
	slices.SortFunc(c.cleared, func(a, b clearedTable) int { return cmp.Compare(a.d.id, b.d.id) })
}

// closure answers the members of candidate id's clear closure, id first:
// stored and declared tables by ID, each declared as decl resolves it.
func (c *comparison) closure(id string) []string {
	members := []string{id}
	for i := 0; i < len(members); i++ {
		for _, t := range c.links(members[i]) {
			if !slices.Contains(members, t) {
				members = append(members, t)
			}
		}
	}
	return members
}

// links answers the tables a clear of table m brings into its closure:
// its declared and stored cascades' children, both ends of each differing
// stored cascade it is an end of, and the tables sharing a ClearGroup
// with it.
func (c *comparison) links(m string) []string {
	out := c.declaredChildren(m)
	for _, ns := range slices.Sorted(maps.Keys(c.ns)) {
		for _, cid := range c.ns[ns].cascades {
			if parent, child := cascadeEnds(cid); parent == m {
				out = append(out, child)
			}
		}
	}
	for _, e := range c.differing {
		if e[0] == m || e[1] == m {
			out = append(out, e[0], e[1])
		}
	}
	return append(out, c.groupMates(m)...)
}

// A declared child whose ID the file stores in another namespace adds no
// edge: the stored table is not that child.
func (c *comparison) declaredChildren(m string) []string {
	d := c.decl[m]
	if d == nil {
		return nil
	}
	var out []string
	for _, cs := range d.cascades {
		if c.decl[cs.child.id] == cs.child {
			out = append(out, cs.child.id)
		}
	}
	return out
}

// groupMates answers the tables, m included, sharing a ClearGroup with m.
func (c *comparison) groupMates(m string) []string {
	var out []string
	groups := c.groupsOf(m)
	for _, t := range c.tableIDs() {
		if slices.ContainsFunc(c.groupsOf(t), func(g string) bool { return slices.Contains(groups, g) }) {
			out = append(out, t)
		}
	}
	return out
}

// cascadeEnds answers the parent and child table IDs of the stored
// cascade identity id.
func cascadeEnds(id []byte) (parent, child string) {
	r := byteReader{b: id}
	r.str()
	return r.str(), r.str()
}

// cascadeFields answers the name, parent table ID and revision of the
// stored cascade identity id.
func cascadeFields(id []byte) (name, parent, revision string) {
	r := byteReader{b: id}
	name, parent = r.str(), r.str()
	r.str()
	r.bytes()
	r.byte1()
	return name, parent, r.str()
}

// tableIDs answers every stored and declared table ID, sorted.
func (c *comparison) tableIDs() []string {
	ids := slices.Collect(maps.Keys(c.tables))
	for id := range c.decl {
		if _, ok := c.tables[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// groupsOf answers the ClearGroup names table id is stored with and
// declared with.
func (c *comparison) groupsOf(id string) []string {
	var out []string
	if st, ok := c.tables[id]; ok && st.entry.clearGroup != "" {
		out = append(out, st.entry.clearGroup)
	}
	if d := c.decl[id]; d != nil && d.clearGroup != "" {
		out = append(out, d.clearGroup)
	}
	return out
}

// blocks answers why closure member id blocks its closure, or "" when it
// does not: a kept side, a table the build does not declare, or a
// finding a clear does not resolve on the table or its namespace.
func (c *comparison) blocks(id string) string {
	st, stored := c.tables[id]
	d := c.decl[id]
	switch {
	case stored && !st.m.clearable:
		return "stored as kept"
	case d != nil && !d.ns.clearable:
		return "declared kept"
	case d == nil:
		return "unknown to this build"
	}
	for _, key := range [][2]string{{d.ns.id, ""}, {d.ns.id, d.id}} {
		if td := c.diffs[key]; td != nil {
			for _, r := range blockingReasons {
				if slices.ContainsFunc(td.findings, func(f finding) bool { return f.reason == r }) {
					return string(r) + " finding"
				}
			}
		}
	}
	return ""
}

// refuseClosure gives each candidate among members its triggers as
// kept-table findings and every block.
func (c *comparison) refuseClosure(members []string, blocks []finding) {
	for _, id := range members {
		cc := c.candidates[id]
		if cc == nil {
			continue
		}
		for _, f := range slices.Concat(cc.findings, blocks) {
			c.add(Difference{Namespace: cc.d.ns.id, Table: cc.d.id, Name: cc.d.name}, f)
		}
	}
}

// clearClosure records every stored member of members as cleared, a
// member that is no candidate caused by the first candidate, in ID order,
// whose closure holds it, and drops what the
// clear resolves on them: a sealed finding, a step the tag lacks, a
// structure to stage or drop and the decode pass's damaged rows, since the
// whole table bucket goes.
func (c *comparison) clearClosure(members []string) {
	cause := c.causes(slices.DeleteFunc(slices.Sorted(slices.Values(members)), func(id string) bool { return c.candidates[id] == nil }))
	for _, id := range members {
		if _, stored := c.tables[id]; !stored {
			continue
		}
		ct := clearedTable{d: c.decl[id]}
		if cc := c.candidates[id]; cc != nil {
			ct.reason, ct.findings = cc.reason(), cc.findings
		} else {
			ct.reason, ct.cause = c.reachedBy(id, members), cause[id]
		}
		c.cleared = append(c.cleared, ct)
		key := [2]string{ct.d.ns.id, id}
		if td := c.diffs[key]; td != nil {
			td.findings = slices.DeleteFunc(td.findings, func(f finding) bool { return f.reason == FindingSealed })
			if len(td.findings) == 0 {
				delete(c.diffs, key)
			}
		}
		c.blocked = slices.DeleteFunc(c.blocked, func(b blockedStep) bool { return b.table == id })
		c.builds = slices.DeleteFunc(c.builds, func(ix *indexDef) bool { return ix.table.id == id })
		c.counts = slices.DeleteFunc(c.counts, func(ct *counterDef) bool { return ct.table.id == id })
		c.dropped = slices.DeleteFunc(c.dropped, func(ds droppedStructure) bool { return ds.d.id == id })
		c.damaged = slices.DeleteFunc(c.damaged, func(dr DamagedRows) bool { return dr.Table == id })
	}
}

// causes maps each table the closures of starts reach to the first of
// starts whose closure holds it.
func (c *comparison) causes(starts []string) map[string]string {
	out := map[string]string{}
	for _, id := range starts {
		for _, t := range c.closure(id) {
			if _, ok := out[t]; !ok {
				out[t] = id
			}
		}
	}
	return out
}

// reachedBy is the journal reason of a member that is no candidate:
// ClearCascade when a cascade from another member reaches it, else
// ClearGrouped.
func (c *comparison) reachedBy(id string, members []string) ClearReason {
	for _, m := range members {
		if slices.Contains(c.declaredChildren(m), id) {
			return ClearCascade
		}
	}
	for _, m := range c.ns {
		for _, cid := range m.cascades {
			if parent, child := cascadeEnds(cid); child == id && slices.Contains(members, parent) {
				return ClearCascade
			}
		}
	}
	return ClearGrouped
}

// clearedEntry rewrites the build's entry e of a cleared table from
// stored, its stored entry: it keeps every stored
// reservation except a constraint reservation the build redeclares and a
// member reservation of a value revision other than the build's, beside
// the build's own.
func clearedEntry(e, stored *tableEntry, d *tableDef) {
	kept := make([][]byte, 0, len(stored.reservations))
	for _, rec := range stored.reservations {
		r := byteReader{b: rec}
		switch r.byte1() {
		case recordRemoval:
			kind := RemovalKind(r.byte1())
			name, revision := r.str(), r.str()
			if kind == RemoveIndex && slices.ContainsFunc(d.indexes, func(ix *indexDef) bool {
				return ix.unique && ix.name == name && ix.revision == revision
			}) {
				continue
			}
		case recordDrop:
			r.bytes()
			if r.str() != d.valueRevision {
				continue
			}
		}
		kept = append(kept, rec)
	}
	e.reservations = unionRecords(e.reservations, kept)
}

// cascadeReservation is the namespace-scoped reservation record that
// names cs.
func cascadeReservation(cs *cascadeDef) []byte {
	return appendString(removalRecord(RemoveCascade, cs.name, cs.revision), cs.parent.id)
}
