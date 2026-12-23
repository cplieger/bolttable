package bolttable

func SetSlotWaitHook(fn func(op string)) (restore func()) {
	prev := slotWaitHook
	slotWaitHook = fn
	return func() { slotWaitHook = prev }
}

func SetCloseLeaseHook(fn func()) (restore func()) {
	prev := closeLeaseHook
	closeLeaseHook = fn
	return func() { closeLeaseHook = prev }
}

func SetLiveOpenHook(fn func(*Live, *DB)) { liveOpenHook = fn }
