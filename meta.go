package bolttable

import "go.etcd.io/bbolt"

// metaBefore places a failed Commit of e whose ID was attempted, still
// under its writer: true when a read transaction, through the page cache
// the engine's writes share with its mapping, serves the predecessor's
// meta. A read that cannot begin, or panics, is no evidence either way.
func metaBefore(e *bbolt.DB, attempted int) bool {
	served, ok := servedID(e)
	return ok && servesPredecessor(served, attempted)
}

// servesPredecessor reports whether served, the ID the engine serves
// after a failed Commit, is the predecessor's (attempted-1 under the one
// writer): nothing of the transaction is visible then. The attempted ID
// means it is visible, and any other ID cannot be placed.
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
