package bolttable

func init() { refusalCheck = true }

// SetBucketWriteFault makes the nth engine bucket write the pipeline
// makes from now answer err, once.
func SetBucketWriteFault(n int, err error) (restore func()) {
	prev := nthWrite
	nthWrite = writeFaultSeam{n: n, err: err}
	return func() { nthWrite = prev }
}

// SetCursorHook calls f inside each mutation's engine read of its stored
// row, where a memory fault is the file's.
func SetCursorHook(f func()) (restore func()) {
	prev := cursorHook
	cursorHook = f
	return func() { cursorHook = prev }
}

// SetFaultHook runs f at the start of each guarded engine body with its
// site's name.
func SetFaultHook(f func(site string)) (restore func()) {
	prev := faultHook
	faultHook = f
	return func() { faultHook = prev }
}

// RefusalCheckOn reports whether this build checks that no clean refusal
// follows a write.
func RefusalCheckOn() bool { return refusalCheck }

// RefusalAfterWritePanics runs a mutation on tx that counts a write and
// then answers a clean refusal, and reports whether it panicked.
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

// RefusalBeforeWritePanics runs a mutation on tx that answers a clean
// refusal having written nothing, and reports whether it panicked.
func RefusalBeforeWritePanics(tx *Tx) (panicked bool) {
	defer func() { panicked = recover() != nil }()
	_ = tx.mutate(func() error { return refused(ErrExists) })
	return false
}
