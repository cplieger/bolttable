package bolttable

import (
	"context"
	"fmt"

	"go.etcd.io/bbolt"
)

// Tx is a write transaction. It is valid only while the function it was
// passed to runs; afterwards every method that returns an error answers
// ErrTxDone, and Read, Context, Op and Err answer the values they answered
// before.
type Tx struct {
	fault   error // the first fault a mutation returned
	phys    *physical
	op      Op
	run     runState
	read    ReadTx
	opBound bool
	mutated bool // a mutation was called, so SetOp is refused
}

// Read returns a ReadTx over this transaction that sees its own writes.
func (tx *Tx) Read() *ReadTx { return &tx.read }

// ReadTx reads one consistent snapshot. It is valid only while the
// function View passed it to runs, or while its Tx is.
type ReadTx struct {
	ctx    context.Context //nolint:containedctx // a transaction keeps its call's context for the call's lifetime
	tx     *bbolt.Tx
	schema *Schema
	state  *txState // shared with the Tx it belongs to
	data   *dataFile
	// refused, set on a read-only open, answers a read of a table the
	// open did not admit, or absent for one the file does not hold.
	damage *logDamage     // the open's, nil outside an open's calls
	epoch  [16]byte       // the open's; zero in Create's init
	fp     fingerprintKey // the file's, read once by the open or written by the birth
}

// newTx is a write transaction over p whose Context is ctx, already
// marked.
func newTx(ctx context.Context, p *physical, s *Schema) *Tx {
	return &Tx{phys: p, read: ReadTx{ctx: ctx, tx: p.tx, schema: s, state: new(txState)}}
}

func newReadTx(ctx context.Context, tx *bbolt.Tx, s *Schema) *ReadTx {
	return &ReadTx{ctx: ctx, tx: tx, schema: s, state: new(txState)}
}

// end ends the transaction for every later call, once the calls in
// progress have returned.
func (r *ReadTx) end() { r.state.end() }

// guardRead runs read, which makes only engine calls and copies, and
// answers ErrReadFault for a memory fault in it and ErrInvalidFile for
// any other panic: the engine panics on a page it cannot use, such as one
// of no valid type.
func guardRead[T any](read func() (T, error)) (T, error) {
	var v T
	var err error
	faulted, pe := faultCatch(func() { v, err = read() })
	var zero T
	switch {
	case faulted:
		return zero, pageFault()
	case pe != nil:
		return zero, fmt.Errorf("%w: the engine panicked reading a page", ErrInvalidFile)
	}
	return v, err
}
