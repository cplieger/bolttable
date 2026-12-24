package bolttable

import (
	"context"
	"slices"
)

// Report is what an open found and did.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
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
	// left out, and DamagedFile the file that keeps them, one JSON object a
	// line: the table, the key and the value in base64, and the value as text.
	Damaged     int
	DamagedFile string
	// Restore is the last restore: this open's, or an earlier one's; nil when
	// there was none.
	Restore *RestoreInfo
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
		New: db.isNew, Restore: db.restore, Copy: db.copy, Damaged: db.damaged, DamagedFile: db.damagedFile, Emptied: slices.Clone(db.emptied), ToFill: toFill(tx.tx),
	}
}
