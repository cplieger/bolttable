package bolttable

// Commit the planted manifest in a separate Update so Clear sees it
// without tripping its first-write check.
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
