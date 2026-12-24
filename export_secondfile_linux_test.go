package bolttable

// SetSortBytes makes a sorter write a run every n bytes, and answers the
// undo.
func SetSortBytes(n int) func() {
	was := sortBytes
	sortBytes = n
	return func() { sortBytes = was }
}

// SetSwapHook sets what runs before each step of the swap.
func SetSwapHook(h func(step string) error) { swapHook = h }

// StoredForms answers the description of each table r's file stores, by its
// ID.
func StoredForms(r *ReadTx) map[string]string {
	out := map[string]string{}
	_ = r.tx.Bucket(libraryBucket).Bucket(tablesBucket).ForEach(func(k, v []byte) error {
		out[string(k)] = string(v)
		return nil
	})
	return out
}

// DeclaredForms answers the description of each table s declares, by its
// ID.
func DeclaredForms(s *Schema) map[string]string {
	out := map[string]string{}
	for _, d := range s.tables {
		out[d.id] = string(d.tableForm().encode())
	}
	return out
}
