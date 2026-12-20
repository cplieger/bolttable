package bolttable

import "runtime"

// SetLatchHook calls f at each step of the fence latch, after the step:
// 2 once the gap delivery is appended, 3 once the fence is published.
func SetLatchHook(f func(step int)) (restore func()) {
	prev := latchHook
	latchHook = f
	return func() { latchHook = prev }
}

// SetRollbackHook runs f in place of every engine rollback of a write
// transaction, given the engine's own, until restore is called.
func SetRollbackHook(f func(rollback func() error) error) (restore func()) {
	prev := rollbackHook
	rollbackHook = f
	return func() { rollbackHook = prev }
}

// SetRollbackPanicFirst makes every engine rollback of a write transaction
// panic before it runs, leaving the engine's writer lock held, until
// restore is called.
func SetRollbackPanicFirst() (restore func()) {
	prev := rollbackHook
	rollbackHook = func(func() error) error { panic("engine rollback") }
	return func() { rollbackHook = prev }
}

// SetRollbackPanicWith makes every engine rollback of a write
// transaction panic with v after it ran, until restore is called.
func SetRollbackPanicWith(v any) (restore func()) {
	prev := rollbackHook
	rollbackHook = func(rollback func() error) error {
		_ = rollback()
		panic(v)
	}
	return func() { rollbackHook = prev }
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

// SetRollbackGoexitFirst makes every engine rollback of a write
// transaction end its goroutine through runtime.Goexit before it runs,
// leaving the engine's writer lock held, until restore is called.
func SetRollbackGoexitFirst() (restore func()) {
	prev := rollbackHook
	rollbackHook = func(func() error) error { runtime.Goexit(); return nil }
	return func() { rollbackHook = prev }
}
