package bolttable

import (
	"errors"
	"fmt"
	"runtime/debug"
)

// Test seams, off outside tests: refusalCheck panics when a clean refusal
// follows a write, cursorHook runs inside each mutation's engine read of
// its stored row, and nthWrite fails the nth pipeline bucket write.
var (
	refusalCheck bool
	cursorHook   func()
	nthWrite     writeFaultSeam
)

type writeFaultSeam struct {
	err error
	n   int
}

// Err returns the first fault a mutation of the transaction returned, nil
// while it has none. After a fault every later mutation does nothing and
// returns this same value, reads keep working, and the transaction never
// commits.
func (tx *Tx) Err() error { return tx.fault }

// refusal carries a clean refusal out of the write primitive, so mutate
// tells it from a fault wrapping the same sentinel, such as an index
// function's error that wraps ErrExists.
type refusal struct{ err error }

func (r refusal) Error() string { return r.err.Error() }

func refused(err error) error { return refusal{err: err} }

// mutate runs one mutation: a nil or ended transaction answers ErrTxDone,
// a poisoned one its fault, a clean refusal comes back unwrapped, and any
// other error poisons the transaction.
func (tx *Tx) mutate(do func() error) error {
	if tx == nil || !tx.read.state.enter() {
		return ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return tx.fault
	}
	tx.mutated = true
	before := tx.phys.writes
	err := guardMutation(do)
	if r, ok := errors.AsType[refusal](err); ok {
		if refusalCheck && tx.phys.writes != before {
			panic("bolttable: a clean refusal followed a write")
		}
		return r.err
	}
	if err != nil {
		tx.fault = err
	}
	return err
}

// guardMutation answers ErrInvalidFile for a memory fault in do, which
// reads the file's pages through the engine; any other panic is not the
// file's and goes on to the caller.
func guardMutation(do func() error) (err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	returned := false
	defer func() {
		if returned {
			return
		}
		switch p := recover(); {
		case isFault(p):
			err = fmt.Errorf("%w: a memory fault reading a page", ErrInvalidFile)
		case p != nil:
			panic(p)
		default:
			err = recoveredPanic(nil)
		}
	}()
	err = do()
	returned = true
	return err
}

// answer is a write function's answer once it returned fnErr: fnErr as is
// unless the transaction is poisoned; then the fault when fnErr is nil,
// fnErr when it already matches the fault, else both joined.
func (tx *Tx) answer(fnErr error) error {
	switch {
	case tx.fault == nil:
		return fnErr
	case fnErr == nil:
		return tx.fault
	case errors.Is(fnErr, tx.fault):
		return fnErr
	}
	return errors.Join(fnErr, tx.fault)
}
