package bolttable

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"

	"go.etcd.io/bbolt"
)

// physical is one engine write transaction and what it keeps across the
// runs it holds: the count of engine writes they made.
type physical struct {
	tx     *bbolt.Tx
	writes int
	ended  bool
}

// Test seams, nil outside tests: txIDHook sees the ID of every engine
// write transaction a writer begins, and commitHook runs every engine
// Commit, given the engine's own.
var (
	txIDHook   func(id int)
	commitHook func(commit func() error) error
)

// beginWrite begins an engine write transaction; the caller holds the
// writer.
func (h *handle) beginWrite() (*physical, error) {
	tx, err := h.begin(true)
	if err != nil {
		return nil, engineFault("begin a write transaction", err)
	}
	if txIDHook != nil {
		txIDHook(tx.ID())
	}
	return &physical{tx: tx}, nil
}

func (p *physical) rollback() {
	if !p.ended {
		p.ended = true
		_ = p.tx.Rollback()
	}
}

// commit is the commit step for p, whose runs all succeeded, under the
// writer: nil, or an error wrapping ErrCommit or ErrCommitUnknown. A
// transaction with no engine write rolls back and answers nil, since
// bbolt v1.5.1's Tx.Commit syncs the freelist and meta pages even when
// nothing changed (tx.go, commitFreelist).
func (h *handle) commit(p *physical) error {
	if p.writes == 0 {
		p.rollback()
		return nil
	}
	attempted := p.tx.ID()
	cause := commitEngine(p.tx)
	if cause == nil {
		p.ended = true
		return nil
	}
	p.rollback()
	if h.metaCheck(attempted) == commitKnown {
		return commitFailure(ErrCommit, cause, true)
	}
	return commitFailure(ErrCommitUnknown, cause, false)
}

// commitEngine calls the engine's Commit, recovering a panic inside it:
// a memory fault reading a page answers ErrInvalidFile, any other panic
// its *PanicError.
func commitEngine(tx *bbolt.Tx) (err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if v := recover(); v != nil {
			if isFault(v) {
				err = fmt.Errorf("%w: a memory fault reading a page", ErrInvalidFile)
				return
			}
			err = recoveredPanic(v)
		}
	}()
	if commitHook != nil {
		return commitHook(tx.Commit)
	}
	return tx.Commit()
}

// commitFailure wraps cause under the commit sentinel s. An engine error
// is kept as text only; an ErrInvalidFile cause stays in the chain only
// under a known failure, so an unknown outcome wraps exactly one commit
// sentinel and classes unwritable.
func commitFailure(s, cause error, known bool) error {
	if isEngineError(cause) || (!known && errors.Is(cause, ErrInvalidFile)) {
		return fmt.Errorf("%w: %v", s, cause)
	}
	return fmt.Errorf("%w: %w", s, cause)
}

// isFault reports whether v is the runtime's error for a memory fault
// under debug.SetPanicOnFault, the one panic value that carries the
// faulting address (https://pkg.go.dev/runtime/debug#SetPanicOnFault).
func isFault(v any) bool {
	_, ok := v.(interface {
		runtime.Error
		Addr() uintptr
	})
	return ok
}
