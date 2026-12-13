package bolttable

import (
	"context"
	"slices"

	"go.etcd.io/bbolt"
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
	Upgrade UpgradeReport
	// UndeclaredSealed names, by qualified name, each table the file stores
	// Sealed that the build does not declare and that holds a row;
	// storecmd's rotate-key refuses while one stands.
	UndeclaredSealed []string
	Epoch            [16]byte // the open's epoch
	Cause            OpenCause
}

// UpgradeReport says what an open's upgrade did. Report, the open hook's
// and Live.Report's, carries it.
type UpgradeReport struct {
	// Damaged lists, per table, the rows the decode pass could not parse:
	// table ID, count, up to 8 key fingerprints.
	Damaged []DamagedRows
}

// DamagedRows is one table's rows the decode pass skipped.
type DamagedRows struct {
	Namespace, Table string
	Keys             []string
	Count            int
}

// UpgradeReport returns what this open's upgrade did. The slices are
// copies.
func (db *DB) UpgradeReport() UpgradeReport {
	damaged := make([]DamagedRows, 0, len(db.upgrade.Damaged))
	for _, d := range db.upgrade.Damaged {
		d.Keys = slices.Clone(d.Keys)
		damaged = append(damaged, d)
	}
	return UpgradeReport{Damaged: damaged}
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
	err := db.view(ctx, func(tx *ReadTx) error {
		r = db.buildReport(tx)
		return nil
	}, db.pin)
	return r, err
}

// buildReport builds the open's report in tx.
func (db *DB) buildReport(tx *ReadTx) Report {
	r := Report{Cause: db.cause, Epoch: db.epoch, Upgrade: db.UpgradeReport()}
	for _, t := range db.sealed {
		if rowsOf(tx.tx, t.ns, t.id) {
			r.UndeclaredSealed = append(r.UndeclaredSealed, t.name)
		}
	}
	return r
}

// rowsOf reports whether table id of namespace ns holds a row in tx.
func rowsOf(tx *bbolt.Tx, ns, id string) bool {
	nsb := tx.Bucket([]byte(ns))
	if nsb == nil {
		return false
	}
	tb := nsb.Bucket([]byte(id))
	if tb == nil {
		return false
	}
	rows := tb.Bucket(rowsBucket)
	if rows == nil {
		return false
	}
	k, _ := rows.Cursor().First()
	return k != nil
}
