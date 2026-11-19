package snapshot

// Files holds the three live paths' locks for the process's life and what
// Recover found at this start.
type Files struct {
	paths Paths
}
