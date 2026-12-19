package bolttable

import (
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

func (u UpgradeReport) clone() UpgradeReport {
	damaged := make([]DamagedRows, 0, len(u.Damaged))
	for _, d := range u.Damaged {
		d.Keys = slices.Clone(d.Keys)
		damaged = append(damaged, d)
	}
	u.Cleared, u.Damaged = cloneEntries(u.Cleared), damaged
	return u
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
