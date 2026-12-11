package bolttable

// CounterBucketName is the name of a table's counters bucket, as
// SetBucketWriteRecorder reports its writes.
var CounterBucketName = string(countersBucket)

// PutStoredTotal writes value as c's stored total.
func PutStoredTotal[K, V any](tx *Tx, c *Counter[K, V], value []byte) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).Bucket(countersBucket).Put([]byte(c.def.name), value)
}

// DeleteStoredTotal removes c's stored total.
func DeleteStoredTotal[K, V any](tx *Tx, c *Counter[K, V]) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).Bucket(countersBucket).Delete([]byte(c.def.name))
}

// DeleteCounterBucket removes the counters bucket of c's table.
func DeleteCounterBucket[K, V any](tx *Tx, c *Counter[K, V]) error {
	tx.phys.writes++
	return tableBucket(tx.read.tx, c.def.table).DeleteBucket(countersBucket)
}

// SkipDeleteTotals makes the next n row deletes write no counter total.
func SkipDeleteTotals(n int) (restore func()) {
	prev := skipDeleteTotals
	skipDeleteTotals = n
	return func() { skipDeleteTotals = prev }
}
