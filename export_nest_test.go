package bolttable

// NewTxState answers a fresh transaction state's enter, exit and end.
func NewTxState() (enter func() bool, exit, end func()) {
	s := new(txState)
	return s.enter, s.exit, s.end
}
