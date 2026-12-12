package bolttable

// SetSlotWaitHook makes fn run as a Live's Open, Reopen or Close starts
// waiting for the maintenance slot, with "open", "reopen" or "close", and
// answers the function that restores the hook before.
func SetSlotWaitHook(fn func(op string)) (restore func()) {
	prev := slotWaitHook
	slotWaitHook = fn
	return func() { slotWaitHook = prev }
}
