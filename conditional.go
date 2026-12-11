package bolttable

// red stub: replaced by the implementation commit.

// Insert writes v at k, which must hold no row yet.
func (t *Table[K, V]) Insert(tx *Tx, k K, v *V) error { return t.Put(tx, k, v) }

// UpdateExisting replaces the row at k, which must exist.
func (t *Table[K, V]) UpdateExisting(tx *Tx, k K, v *V) error { return t.Put(tx, k, v) }
