package bolttable

// Run f inside engineRead's guard so injected faults are handled as
// engine failures.
func SetEngineReadFault(f func()) (restore func()) {
	prev := readFaultHook
	readFaultHook = f
	return func() { readFaultHook = prev }
}

// Plant a nested bucket to exercise corruption a table write cannot create.
func PutNestedBucket(tx *Tx, t TableRef, key []byte) error {
	tx.phys.writes++
	rows := tableBucket(tx.read.tx, t.table()).Bucket(rowsBucket)
	if err := rows.Delete(key); err != nil {
		return err
	}
	_, err := rows.CreateBucket(key)
	return err
}

// Plant a nested bucket to exercise corruption an index write cannot create.
func PutNestedIndexBucket[K, V any](tx *Tx, ix *Index[K, V], key []byte) error {
	tx.phys.writes++
	b := tableBucket(tx.read.tx, ix.def.table).Bucket(ix.def.bucket)
	if err := b.Delete(key); err != nil {
		return err
	}
	_, err := b.CreateBucket(key)
	return err
}
