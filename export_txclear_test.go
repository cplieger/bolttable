package bolttable

// PutStoredManifest writes b as namespace ns's stored manifest in tx, so a
// later transaction's snapshot holds a stored contract the open did not
// compare.
func PutStoredManifest(tx *Tx, ns string, b []byte) error {
	if !tx.read.state.enter() {
		return ErrTxDone
	}
	defer tx.read.state.exit()
	if err := tx.read.tx.Bucket(libraryBucket).Bucket([]byte("manifest")).Put([]byte(ns), b); err != nil {
		return err
	}
	tx.phys.writes++
	return nil
}
