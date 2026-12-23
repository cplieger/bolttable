package bolttable

import (
	"cmp"
	"maps"
	"slices"
)

// This order sets which finding supplies the journal reason when several
// findings trigger a clear.
var clearOrder = []FindingReason{FindingCodec, FindingDescriptorFormat, FindingMemberKind, FindingConstraint, FindingReserved, FindingDescriptor}

var clearReasons = map[FindingReason]ClearReason{
	FindingCodec: ClearCodec, FindingDescriptorFormat: ClearDescriptorFormat, FindingMemberKind: ClearMemberKind,
	FindingConstraint: ClearConstraint, FindingReserved: ClearConstraint, FindingDescriptor: ClearDescriptor,
}

// blockingReasons are the findings a clear does not resolve, so a closure
// member holding one blocks its closure.
var blockingReasons = []FindingReason{FindingFeature, FindingReserved, FindingCallback, FindingClearBlocked}

type clearCandidate struct {
	d        *tableDef
	findings []finding
}

func (cc *clearCandidate) reason() ClearReason {
	return clearReasons[cc.findings[0].reason]
}

type clearedTable struct {
	d        *tableDef
	reason   ClearReason
	cause    string
	findings []finding
}

// Callers must confirm the table is stored and clearable in both the
// file and the declaration before recording a trigger.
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

// Merge overlapping closures so a shared table cannot be cleared as
// part of one closure while another is refused. Decide every block
// before a refusal adds its findings.
func (c *comparison) closures() {
	ids := slices.Sorted(maps.Keys(c.candidates))
	var merged [][]string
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

// Keep stored links in the closure so changing a cascade or ClearGroup
// cannot bypass the file's existing relationships when clearing.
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

func cascadeEnds(id []byte) (parent, child string) {
	r := byteReader{b: id}
	r.str()
	return r.str(), r.str()
}

func cascadeFields(id []byte) (name, parent, revision string) {
	r := byteReader{b: id}
	name, parent = r.str(), r.str()
	r.str()
	r.bytes()
	r.byte1()
	return name, parent, r.str()
}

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

// Replacing the whole bucket makes work on its old contents obsolete.
// For a table without a trigger, pick the lowest candidate ID that
// reaches it so the journal cause stays deterministic.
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

// Preserve stored reservations across a clear. Drop a unique-index
// reservation if the build redeclares that exact index, and a member
// reservation if it belongs to a different value revision.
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

func cascadeReservation(cs *cascadeDef) []byte {
	return appendString(removalRecord(RemoveCascade, cs.name, cs.revision), cs.parent.id)
}
