package bolttable

// SetEngineReadFault makes f run inside every read's engine access, where
// a panic stands for the engine meeting a page it cannot read.
func SetEngineReadFault(f func()) (restore func()) {
	prev := readFaultHook
	readFaultHook = f
	return func() { readFaultHook = prev }
}

// PutNestedBucket creates a nested bucket at the encoded key in t's rows
// bucket, in place of any row stored there, which no table holds.
func PutNestedBucket(tx *Tx, t TableRef, key []byte) error {
	tx.phys.writes++
	rows := tableBucket(tx.read.tx, t.table()).Bucket(rowsBucket)
	if err := rows.Delete(key); err != nil {
		return err
	}
	_, err := rows.CreateBucket(key)
	return err
}

// PutNestedIndexBucket creates a nested bucket at key in ix's bucket, in
// place of any entry stored there, which no index holds.
func PutNestedIndexBucket[K, V any](tx *Tx, ix *Index[K, V], key []byte) error {
	tx.phys.writes++
	b := tableBucket(tx.read.tx, ix.def.table).Bucket(ix.def.bucket)
	if err := b.Delete(key); err != nil {
		return err
	}
	_, err := b.CreateBucket(key)
	return err
}
