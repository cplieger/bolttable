package bolttable

func init() { refusalCheck = true }

// Inject err once on call n to Tx.wrote after the storage operation.
func SetBucketWriteFault(n int, err error) (restore func()) {
	prev := nthWrite
	nthWrite = writeFaultSeam{n: n, err: err}
	return func() { nthWrite = prev }
}

// Run f inside the mutation guard just before the stored-row lookup so
// an injected memory fault becomes ErrReadFault.
func SetCursorHook(f func()) (restore func()) {
	prev := cursorHook
	cursorHook = f
	return func() { cursorHook = prev }
}

// Pass the site to f inside guardFault before its body. At "write begin",
// call f with panic-on-fault disabled.
func SetFaultHook(f func(site string)) (restore func()) {
	prev := faultHook
	faultHook = f
	return func() { faultHook = prev }
}

func RefusalCheckOn() bool { return refusalCheck }

func RefusalAfterWritePanics(tx *Tx) (panicked bool) {
	defer func() {
		panicked = recover() != nil
		tx.phys.writes--
	}()
	_ = tx.mutate(func() error {
		tx.phys.writes++
		return refused(ErrExists)
	})
	return false
}

func RefusalBeforeWritePanics(tx *Tx) (panicked bool) {
	defer func() { panicked = recover() != nil }()
	_ = tx.mutate(func() error { return refused(ErrExists) })
	return false
}
