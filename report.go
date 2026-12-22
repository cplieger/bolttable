package bolttable

import (
	"bytes"
	"context"
	"slices"
)

// OpenCause says why an open happened.
type OpenCause int

// The open causes.
const (
	OpenStart  OpenCause = iota + 1 // Live.Open, or a plain Open
	OpenReopen                      // Live.Reopen of the same file: a fence lifted, a failed hook retried, an index rebuilt
)

// String returns "start" or "reopen".
func (c OpenCause) String() string {
	switch c {
	case OpenStart:
		return "start"
	case OpenReopen:
		return "reopen"
	}
	return "unknown"
}

// Report says what an open found and did.
type Report struct {
	PendingResets []JournalEntry // ReadTx.PendingResets when the report was built
	// Reach lists each store path (the private directory, the lock file,
	// the data file) whose reach is wider than its owner's, or unproven, as
	// filesafe's checks answered at this open; empty when none is.
	Reach   []PathReach
	Upgrade UpgradeReport
	// UndeclaredSealed counts the tables the file stores Sealed that the
	// build does not declare.
	UndeclaredSealed int
	Cause            OpenCause
	Epoch            [16]byte // the open's epoch
}

// PathReach is one store path whose reach is wider than its owner's, or
// unproven. It names no path and no principal beyond its kind. Grant is
// health's data_reach_wide grant: the reach's widest class in health's
// order, or unproven.
type PathReach struct {
	PathKind string // "directory" (the private directory), "lock" or "data"
	Grant    string // group, other, acl_user, acl_group, acl_everyone or unproven
}

// UpgradeReport says what an open's upgrade did. Report, the open hook's
// and Live.Report's, carries it.
type UpgradeReport struct {
	// Copy is the path of the copy the open took
	// (<private>/copies/old-<n>), or empty.
	Copy string
	// Created names the tables the open created and the structures it
	// added to a kept table, Rebuilt the structures it rebuilt over a kept
	// table where the file held one of that name and family (counter, or
	// index), Removed the structures and reservations it took off a kept
	// table: "app.tasks", "app.tasks index by_project (revision k2)",
	// sorted. A stored name or revision the build does not declare reads
	// [*]. Cleared covers the cleared tables.
	Created, Rebuilt, Removed []string
	// Recorded names each kept table whose stored declaration the open
	// rewrote (its descriptor, name, Silent, Sealed or clear group) and
	// each reservation it recorded on one, in the same form, sorted.
	Recorded []string
	// Cleared holds the journal entries the open's clears wrote, each with
	// its reason and typed findings (JournalEntry.Findings).
	Cleared []JournalEntry
	// Damaged lists, per table, the rows the decode pass or staging could
	// not read: table ID, count, up to 8 key fingerprints.
	Damaged []DamagedRows
	// Attempt is the attempt number the open's library transactions ran
	// under; 0 when the open changed nothing.
	Attempt uint64
}

// DamagedRows is one table's rows the decode pass or staging skipped.
type DamagedRows struct {
	Namespace, Table string
	Keys             []string
	Count            int
}

// UpgradeReport returns what this open's upgrade did. The slices are
// copies.
func (db *DB) UpgradeReport() UpgradeReport { return db.upgrade.clone() }

func (u *UpgradeReport) clone() UpgradeReport {
	c := *u
	c.Damaged = make([]DamagedRows, 0, len(u.Damaged))
	for _, d := range u.Damaged {
		d.Keys = slices.Clone(d.Keys)
		c.Damaged = append(c.Damaged, d)
	}
	c.Cleared = cloneEntries(u.Cleared)
	c.Created, c.Rebuilt, c.Removed, c.Recorded = slices.Clone(u.Created), slices.Clone(u.Rebuilt), slices.Clone(u.Removed), slices.Clone(u.Recorded)
	return c
}

type changeLists struct{ created, rebuilt, removed, recorded []string }

func (c *comparison) changes(p *plan, rules carryRules) changeLists {
	ch := changeLists{recorded: p.changes.recorded, removed: p.changes.removed}
	for _, d := range p.created {
		ch.created = append(ch.created, d.qualified())
	}
	for _, t := range p.staged {
		c.staged(t, &ch)
	}
	for _, ds := range p.dropped {
		ch.removed = append(ch.removed, ds.d.qualified()+" "+c.s.render(new(ds.d.derivedPiece(ds.id))))
	}
	c.cascadeChanges(rules, &ch)
	for _, l := range []*[]string{&ch.created, &ch.rebuilt, &ch.removed, &ch.recorded} {
		slices.Sort(*l)
	}
	return ch
}

// kept answers d's stored table when the open keeps it: stored at d's
// place and not cleared. A created or cleared table's structures and
// reservations come with it, so no list names them.
func (c *comparison) kept(d *tableDef, rules carryRules) (storedTable, bool) {
	st, ok := c.storedAt(d)
	return st, ok && rules.cleared[d.id] == nil
}

// staged counts a structure as rebuilt where the file stores one at its
// storage, both index kinds sharing i:<name>.
func (c *comparison) staged(t *stagedTable, ch *changeLists) {
	st, _ := c.storedAt(t.d)
	for _, id := range t.ids() {
		list := &ch.created
		if slices.ContainsFunc(st.entry.derived, func(s derivedID) bool { return s.name == id.name && (s.kind == 'c') == (id.kind == 'c') }) {
			list = &ch.rebuilt
		}
		*list = append(*list, t.d.qualified()+" "+c.s.render(new(t.d.derivedPiece(id))))
	}
}

func (c *comparison) cascadeChanges(rules carryRules, ch *changeLists) {
	for _, d := range c.s.tables {
		if st, ok := c.kept(d, rules); ok {
			c.declaredCascadeChanges(d, st, ch)
		}
	}
	for ns, m := range c.ns {
		for _, id := range m.cascades {
			if text, ok := c.removedCascade(ns, id, rules); ok {
				ch.removed = append(ch.removed, text)
			}
		}
	}
}

func (c *comparison) declaredCascadeChanges(d *tableDef, st storedTable, ch *changeLists) {
	for _, cs := range d.cascades {
		if !holds(st.m.cascades, cs.identity()) {
			ch.created = append(ch.created, d.qualified()+" "+c.s.render(new(d.cascadePiece(cs))))
		}
	}
}

// withdrawn names each cascade reservation of a kept parent that stored
// holds and written drops.
func (c *comparison) withdrawn(ns *Namespace, stored, written *manifest, rules carryRules) []string {
	var out []string
	for _, rec := range stored.cascadeReservations {
		if holds(written.cascadeReservations, rec) {
			continue
		}
		r := byteReader{b: rec}
		r.byte1()
		r.byte1()
		name, revision, parent := r.str(), r.str(), r.str()
		if d := c.s.tableOf(ns.id, parent); d != nil {
			if _, ok := c.kept(d, rules); ok {
				out = append(out, d.qualified()+" "+c.s.reserved(&piece{kind: pieceCascade, ns: ns.id, name: name, revision: revision}))
			}
		}
	}
	return out
}

func (c *comparison) removedCascade(ns string, id []byte, rules carryRules) (string, bool) {
	name, parent, revision := cascadeFields(id)
	d := c.s.tableOf(ns, parent)
	if d == nil || !rules.removed[string(id)] {
		return "", false
	}
	if _, ok := c.kept(d, rules); !ok {
		return "", false
	}
	return d.qualified() + " " + c.s.render(&piece{kind: pieceCascade, ns: ns, table: string(id), name: name, revision: revision}), true
}

// reserved prints p as a reservation.
func (s *Schema) reserved(p *piece) string {
	r := renderer{s: s}
	return r.render(p, FindingReserved)
}

func (c *comparison) recorded(ns *Namespace, written *manifest, rules carryRules) []string {
	var out []string
	for _, d := range c.s.tables {
		st, ok := c.kept(d, rules)
		if d.ns != ns || !ok {
			continue
		}
		i := slices.IndexFunc(written.tables, func(e tableEntry) bool { return e.id == d.id })
		w, wr := &written.tables[i], &written.records[i]
		if !w.sameDeclaration(st.entry) || wr.name != st.rec.name || wr.silent != st.rec.silent || wr.sealed != st.rec.sealed {
			out = append(out, d.qualified())
		}
		out = append(out, c.reservationsAdded(d, st)...)
	}
	return out
}

// sameDeclaration compares e and o but for their structures and
// reservations.
func (e *tableEntry) sameDeclaration(o *tableEntry) bool {
	return e.keyFormat == o.keyFormat && e.keyRevision == o.keyRevision && e.valueFormat == o.valueFormat && e.valueRevision == o.valueRevision &&
		e.clearGroup == o.clearGroup && e.descFormat == o.descFormat && e.prefix == o.prefix && bytes.Equal(e.desc, o.desc)
}

// reservationsAdded names each reservation d's removals and drops record
// that st does not hold.
func (c *comparison) reservationsAdded(d *tableDef, st storedTable) []string {
	var out []string
	for _, r := range d.removals {
		rec, stored := removalRecord(r.Kind, r.Name, r.Revision), st.entry.reservations
		p := piece{kind: pieceDerived, side: 'u', ns: d.ns.id, table: d.id, name: r.Name, revision: r.Revision}
		switch r.Kind {
		case RemoveCascade:
			rec, stored = appendString(rec, d.id), st.m.cascadeReservations
			p = piece{kind: pieceCascade, ns: d.ns.id, name: r.Name, revision: r.Revision}
		case RemoveExpiry:
			p = literal("expiry " + r.Name + " (reserved under revision " + r.Revision + ")")
		}
		if !holds(stored, rec) {
			out = append(out, d.qualified()+" "+c.s.reserved(&p))
		}
	}
	for _, dr := range d.dropped {
		if dr.Revision == d.valueRevision && !holds(st.entry.reservations, dropRecord(dr)) {
			out = append(out, d.qualified()+" "+reservedMember(dr.Path, dr.Revision))
		}
	}
	return out
}

func (r *Report) clone() Report {
	c := *r
	c.PendingResets, c.Reach, c.Upgrade = cloneEntries(r.PendingResets), slices.Clone(r.Reach), r.Upgrade.clone()
	return c
}

// Epoch returns this open's epoch: 16 random bytes drawn when the open
// begins, never stored. Every open draws a new one, so a reader holding a
// position across opens learns the file under it may have changed.
func (db *DB) Epoch() [16]byte { return db.epoch }

// Epoch returns this read-only open's epoch, drawn as DB.Epoch's is.
func (db *ReadDB) Epoch() [16]byte { return db.epoch }

// Report returns this open's report, built now in one read transaction.
// Its Cause is OpenStart; a Live's open names the Live's cause. It answers
// as View does when the transaction cannot begin.
func (db *DB) Report(ctx context.Context) (Report, error) {
	var r Report
	err := db.view(ctx, func(tx *ReadTx) (err error) {
		r, err = db.buildReport(tx)
		return err
	}, db.pin)
	return r, err
}

// buildReport builds the open's report in tx; a damaged journal entry
// answers PendingResets' *CorruptError.
func (db *DB) buildReport(tx *ReadTx) (Report, error) {
	pending, err := tx.PendingResets()
	if err != nil {
		return Report{}, err
	}
	return Report{Cause: db.cause, Epoch: db.epoch, Upgrade: db.UpgradeReport(), PendingResets: pending, UndeclaredSealed: db.sealed, Reach: slices.Clone(db.reach)}, nil
}
