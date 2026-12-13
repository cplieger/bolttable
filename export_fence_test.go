package bolttable

// SetLatchHook calls f at each step of the fence latch, after the step:
// 2 once the gap delivery is appended, 3 once the fence is published.
func SetLatchHook(f func(step int)) (restore func()) {
	prev := latchHook
	latchHook = f
	return func() { latchHook = prev }
}

// SetRollbackPanic makes every engine rollback of a write transaction
// panic after it ran, until restore is called.
func SetRollbackPanic() (restore func()) {
	prev := rollbackHook
	rollbackHook = func(rollback func() error) error {
		_ = rollback()
		panic("engine rollback")
	}
	return func() { rollbackHook = prev }
}
