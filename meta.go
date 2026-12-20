package bolttable

// metaBefore places a failed Commit whose attempted ID was attempted,
// still under the writer: true when a read transaction serves the
// predecessor's meta, so the failure came before the meta write and
// nothing of the transaction is visible. The read goes through the page
// cache the engine's writes share with its mapping; one that cannot begin,
// or panics, is no evidence either way.
func (h *handle) metaBefore(attempted int) bool {
	served, ok := h.servedID()
	return ok && servesPredecessor(served, attempted)
}

// servesPredecessor compares the ID the engine serves after a failed
// Commit with the predecessor's, attempted-1 under the one writer, by
// equality only: the attempted ID means the meta reached the file, and any
// other ID cannot be placed.
func servesPredecessor(served, attempted int) bool { return served == attempted-1 }

func (h *handle) servedID() (int, bool) {
	id, ok := 0, false
	if pe := catch(func() {
		tx, err := h.begin(false)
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
