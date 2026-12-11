package bolttable

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"slices"

	"go.etcd.io/bbolt"
)

// physical is one engine write transaction and what it keeps across the
// runs it holds: the count of engine writes they made and the drift flags
// they wrote.
type physical struct {
	tx      *bbolt.Tx
	flagged []driftFlag // the tables whose drift flags this transaction wrote, each once
	writes  int
	ended   bool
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

// commit is the commit step under the writer, then one drift.flagged line
// per table whose flags the commit made durable; a failed or unknown
// commit logs none.
func (db *DB) commit(p *physical) error {
	if err := db.handle.commit(p); err != nil {
		return err
	}
	for _, f := range p.flagged {
		eventDriftFlagged.log(db.writer.logger, f.table, f.code)
	}
	return nil
}

// driftFlag is one table's drift-flag write: its ID and the cause's word.
type driftFlag struct{ table, code string }

// flag records that this transaction wrote table's drift flags for code,
// once per table.
func (p *physical) flag(table, code string) {
	if !slices.ContainsFunc(p.flagged, func(f driftFlag) bool { return f.table == table }) {
		p.flagged = append(p.flagged, driftFlag{table: table, code: code})
	}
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
