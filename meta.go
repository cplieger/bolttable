package bolttable

import "go.etcd.io/bbolt"

// Probe after rollback while the caller excludes other writers.
// DB.meta can see a write before it syncs because Tx.writeMeta writes
// to the file that bbolt's Unix mmap maps with MAP_SHARED.
// A failed probe leaves the outcome unknown.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go
// https://github.com/etcd-io/bbolt/blob/v1.5.1/tx.go
// https://github.com/etcd-io/bbolt/blob/v1.5.1/bolt_unix.go
func metaBefore(e *bbolt.DB, attempted int) bool {
	served, ok := servedID(e)
	return ok && servesPredecessor(served, attempted)
}

// Under one writer, serving the predecessor proves the failed commit
// did not make the attempted transaction visible.
func servesPredecessor(served, attempted int) bool { return served == attempted-1 }

func servedID(e *bbolt.DB) (int, bool) {
	id, ok := 0, false
	if pe := catch(func() {
		tx, err := beginTx(e, false)
		if err != nil {
			return
		}
		defer func() { _ = tx.Rollback() }()
		id, ok = tx.ID(), true
	}); pe != nil {
		return 0, false
	}
	return id, ok
}
