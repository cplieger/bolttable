package bolttable

import (
	"context"
	"fmt"
	"time"

	"go.etcd.io/bbolt"
)

// Tx is a write transaction. It is valid only while the function it was
// passed to runs; afterwards every method that returns an error answers
// ErrMisuse, and Read, Context and Err answer the values they answered
// before.
type Tx struct {
	fault error // the first fault a mutation returned
	phys  *physical
	run   runState
	read  ReadTx
}

// Read returns a ReadTx over this transaction that sees its own writes.
func (tx *Tx) Read() *ReadTx { return &tx.read }

// ReadTx reads one consistent snapshot. It is valid only while the
// function View passed it to runs, or while its Tx is.
type ReadTx struct {
	ctx    context.Context //nolint:containedctx // a transaction keeps its call's context for the call's lifetime
	tx     *bbolt.Tx
	schema *Schema
	state  *txState       // shared with the Tx it belongs to
	now    time.Time      // when it began: a record that has ended by then is gone for it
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
// answers errReadFault for a memory fault in it and ErrInvalidFile for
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
