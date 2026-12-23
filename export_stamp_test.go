package bolttable

// PutStampRecord plants b as the stamp record and counts it as a write
// so an update that only plants the record can commit it.
func PutStampRecord(tx *Tx, b []byte) error {
	if err := tx.read.tx.Bucket(libraryBucket).Put([]byte("stamp"), b); err != nil {
		return err
	}
	tx.phys.writes++
	return nil
}

// StampRecord answers the library bucket's stamp record, copied, and
// false when it is absent.
func StampRecord(r *ReadTx) ([]byte, bool) {
	v := r.tx.Bucket(libraryBucket).Get([]byte("stamp"))
	return append([]byte(nil), v...), v != nil
}

func HolderLabels(db *DB) []string {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make([]string, 0, len(db.holders))
	for c := range db.holders {
		out = append(out, c.label)
	}
	return out
}
