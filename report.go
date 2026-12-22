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
	// Created, Rebuilt and Removed name tables and structures in
	// SchemaGolden's form ("grelot.work.tasks", "grelot.work.tasks index
	// by_project (revision k2)"), sorted. A created or cleared table is
	// listed alone: its structures come with it. A stored name or revision
	// the build does not declare reads [*].
	Created, Rebuilt, Removed []string
	// Recorded names the tables whose stored descriptor the open replaced,
	// and each reservation it recorded, in the same form, sorted.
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

// changeLists are a plan's UpgradeReport.Created, Rebuilt, Removed and
// Recorded.
type changeLists struct{ created, rebuilt, removed, recorded []string }

// changes names, sorted, the tables p creates and what it creates,
// rebuilds and removes on the tables the open keeps, beside the records
// p's manifests gathered.
func (c *comparison) changes(p *plan, rules carryRules) changeLists {
	ch := changeLists{recorded: p.changes.recorded}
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
// place and not cleared.
func (c *comparison) kept(d *tableDef, rules carryRules) (storedTable, bool) {
	st, ok := c.storedAt(d)
	return st, ok && rules.cleared[d.id] == nil
}

// staged adds each structure staging builds on t's table to ch: rebuilt
// where the file stores one at its storage, else created.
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

// cascadeChanges adds to ch each declared cascade of a kept parent that
// its stored namespace does not hold, and each stored cascade of a kept
// parent that a tombstone removes.
func (c *comparison) cascadeChanges(rules carryRules, ch *changeLists) {
	for _, d := range c.s.tables {
		st, ok := c.kept(d, rules)
		for _, cs := range d.cascades {
			if ok && !holds(st.m.cascades, cs.identity()) {
				ch.created = append(ch.created, d.qualified()+" "+c.s.render(new(d.cascadePiece(cs))))
			}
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

// removedCascade names the stored cascade id of namespace ns when a
// tombstone removes it from a kept parent.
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

// removalWords name a Removal's kind in a reservation.
var removalWords = map[RemovalKind]string{RemoveIndex: "unique index", RemoveCascade: "cascade", RemoveExpiry: "expiry"}

// recorded names what a commit point writing written records for ns's
// kept tables with no data step: each table whose stored descriptor it
// replaces, and each of the build's reservations the file does not hold.
func (c *comparison) recorded(ns *Namespace, written *manifest, rules carryRules) []string {
	var out []string
	for _, d := range c.s.tables {
		st, ok := c.kept(d, rules)
		if d.ns != ns || !ok {
			continue
		}
		w := written.tables[slices.IndexFunc(written.tables, func(e tableEntry) bool { return e.id == d.id })]
		if w.descFormat != st.entry.descFormat || !bytes.Equal(w.desc, st.entry.desc) {
			out = append(out, d.qualified())
		}
		out = append(out, d.reservationsAdded(st)...)
	}
	return out
}

// reservationsAdded names each reservation d's removals and drops record
// that st does not hold.
func (d *tableDef) reservationsAdded(st storedTable) []string {
	var out []string
	for _, r := range d.removals {
		rec, stored := removalRecord(r.Kind, r.Name, r.Revision), st.entry.reservations
		if r.Kind == RemoveCascade {
			rec, stored = appendString(rec, d.id), st.m.cascadeReservations
		}
		if !holds(stored, rec) {
			out = append(out, d.qualified()+" "+removalWords[r.Kind]+" "+r.Name+" (reserved under revision "+r.Revision+")")
		}
	}
	for _, dr := range d.dropped {
		if dr.Revision == d.valueRevision && !holds(st.entry.reservations, dropRecord(dr)) {
			out = append(out, d.qualified()+" member "+dr.Path.String()+" (reserved under revision "+dr.Revision+")")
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
