package bolttable

// SetSecondFile makes opens update by a second file, with a sorter that
// writes a run every bytes, and answers the undo.
func SetSecondFile(bytes int) func() {
	was, size := secondFileUpdates, sortBytes
	secondFileUpdates, sortBytes = true, bytes
	return func() { secondFileUpdates, sortBytes = was, size }
}

// SetSwapHook sets what runs before each step of the swap.
func SetSwapHook(h func(step string) error) { swapHook = h }
