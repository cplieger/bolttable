package bolttable

// SetSlotWaitHook makes fn run as a Live's Open, Reopen or Close starts
// waiting for the maintenance slot, with "open", "reopen" or "close", and
// answers the function that restores the hook before.
func SetSlotWaitHook(fn func(op string)) (restore func()) {
	prev := slotWaitHook
	slotWaitHook = fn
	return func() { slotWaitHook = prev }
}

// SetCloseLeaseHook makes fn run as a Live's Close, its open closed,
// releases its lease, and answers the function that restores the hook
// before.
func SetCloseLeaseHook(fn func()) (restore func()) {
	prev := closeLeaseHook
	closeLeaseHook = fn
	return func() { closeLeaseHook = prev }
}

// SetLiveOpenHook makes fn see each open a Live admits, for the test
// binary's life.
func SetLiveOpenHook(fn func(*Live, *DB)) { liveOpenHook = fn }
