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
