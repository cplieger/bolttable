package bolttable

import (
	"context"
	"slices"
)

// Report is what an open found and did.
type Report struct {
	// New reports that this open made the store: there was no file.
	New bool
	// Copy is the path of the file from before this open's update, or ""
	// when the open updated nothing.
	Copy string
	// Emptied are the IDs of the namespaces this open's update emptied.
	Emptied []string
	// ToFill are the IDs of the namespaces an update emptied, this one or an
	// earlier, that the app has not reported filled with Tx.Filled.
	ToFill []string
	// Damaged is how many damaged records an open with Options.DropDamaged
	// left out, and DamagedFile the file that keeps them, one JSON object with
	// table, key and value a line.
	Damaged     int
	DamagedFile string
	// Restore is the last restore: this open's, or an earlier one's; nil when
	// there was none.
	Restore *RestoreInfo
	// Reach lists the private directory, the lock file and the data file
	// whose reach is wider than their owner's, or unproven.
	Reach []PathReach
}

// PathReach is one store path whose reach is wider than its owner's, or
// unproven. It names no path and no principal beyond its kind. Grant is
// health's data_reach_wide grant: the reach's widest class in health's
// order, or unproven.
type PathReach struct {
	PathKind string // "directory" (the private directory), "lock" or "data"
	Grant    string // group, other, acl_user, acl_group, acl_everyone or unproven
}

// Report reads what the open found and did, and what is still to fill.
func (db *DB) Report(ctx context.Context) (Report, error) {
	var r Report
	err := db.view(ctx, func(tx *ReadTx) error {
		r = db.buildReport(tx)
		return nil
	})
	return r, err
}

func (db *DB) buildReport(tx *ReadTx) Report {
	return Report{
		New: db.isNew, Restore: db.restore, Copy: db.copy, Damaged: db.damaged, DamagedFile: db.damagedFile, Emptied: slices.Clone(db.emptied), ToFill: toFill(tx.tx), Reach: slices.Clone(db.reach),
	}
}
