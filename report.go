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

// Report is what an open found and did.
type Report struct {
	// Copy is the path of the file from before this open's update, or ""
	// when the open updated nothing.
	Copy string
	// Emptied are the IDs of the namespaces this open's update emptied.
	Emptied []string
	// ToFill are the IDs of the namespaces an update emptied, this one or an
	// earlier, that the app has not reported filled with Tx.Filled.
	ToFill []string
	// Reach lists the private directory, the lock file and the data file
	// whose reach is wider than their owner's, or unproven.
	Reach []PathReach
	Cause OpenCause
	Epoch [16]byte // the open's epoch
}

// PathReach is one store path whose reach is wider than its owner's, or
// unproven. It names no path and no principal beyond its kind. Grant is
// health's data_reach_wide grant: the reach's widest class in health's
// order, or unproven.
type PathReach struct {
	PathKind string // "directory" (the private directory), "lock" or "data"
	Grant    string // group, other, acl_user, acl_group, acl_everyone or unproven
}

// Epoch returns this open's epoch: 16 random bytes drawn when the open
// begins, never stored. Every open draws a new one, so a reader holding a
// position across opens learns the file under it may have changed.
func (db *DB) Epoch() [16]byte { return db.epoch }

// Epoch returns this read-only open's epoch, drawn as DB.Epoch's is.
func (db *ReadDB) Epoch() [16]byte { return db.epoch }

// Report reads what the open found and did, and what is still to fill.
func (db *DB) Report(ctx context.Context) (Report, error) {
	var r Report
	err := db.view(ctx, func(tx *ReadTx) error {
		r = db.buildReport(tx)
		return nil
	}, db.pin)
	return r, err
}

func (db *DB) buildReport(tx *ReadTx) Report {
	return Report{
		Cause: db.cause, Epoch: db.epoch, Copy: db.copy, Emptied: slices.Clone(db.emptied), ToFill: toFill(tx.tx), Reach: slices.Clone(db.reach),
	}
}

func (r *Report) clone() Report {
	c := *r
	c.Emptied, c.ToFill, c.Reach = slices.Clone(r.Emptied), slices.Clone(r.ToFill), slices.Clone(r.Reach)
	return c
}
