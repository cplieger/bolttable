package bolttable

// Pair each successful enter with exit so end can finish.
func NewTxState() (enter func() bool, exit, end func()) {
	s := new(txState)
	return s.enter, s.exit, s.end
}
