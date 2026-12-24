package bolttable

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"

	"go.etcd.io/bbolt"
)

// physical is one engine write transaction and what it keeps across the
// runs it holds.
type physical struct {
	tx       *bbolt.Tx
	panicked func(*PanicError) // abandons the engine when its rollback panics; a DB's also fences the open
	rolled   *PanicError       // that panic: the call that owns p answers it, a DB's fence carries it
	runs     []*Tx             // the runs that succeeded in this transaction, in join order
	writes   int               // the engine writes its runs made
	ended    bool
	// interrupted: a fault or a panic ended the engine's Commit, which the
	// meta check read as not committed.
	interrupted bool
}

// Test seams, nil outside tests: txIDHook sees the ID of every engine
// write transaction a writer begins, commitHook runs every engine Commit
// and rollbackHook every engine Rollback of a write transaction, each
// given the engine's own.
var (
	txIDHook     func(id int)
	commitHook   func(commit func() error) error
	rollbackHook func(rollback func() error) error
)

// errAbandoned is the begin refused on an abandoned engine, whose writer
// lock a panicked rollback still holds.
var errAbandoned = errors.New("the engine's rollback panicked")

// beginWrite begins an engine write transaction; the caller holds the
// writer.
func (h *handle) beginWrite() (*physical, error) {
	if h.ws.abandoned.Load() {
		return nil, h.beginFailure("begin a write transaction", errAbandoned)
	}
	tx, err := h.begin(true)
	if err != nil {
		return nil, h.beginFailure("begin a write transaction", err)
	}
	if txIDHook != nil {
		txIDHook(tx.ID())
	}
	return &physical{tx: tx, panicked: h.abandon}, nil
}

// abandon marks h's engine abandoned after its rollback panicked: the
// engine's close would wait forever on the writer lock the panic left held.
func (h *handle) abandon(*PanicError) { h.ws.abandoned.Store(true) }

// beginWrite begins a write transaction of the DB's writer, which the
// caller holds.
func (db *DB) beginWrite() (*physical, error) {
	p, err := db.handle.beginWrite()
	if err != nil {
		return nil, err
	}
	p.panicked = db.rollbackPanicked
	return p, nil
}

// commit is the commit step under the writer for p's runs: the engine
// commit, then its delivery appended to the chain, before the caller
// releases the writer and runs the delivery. A failed or unknown commit
// delivers no run; latchFailed fences the open after an unknown or
// interrupted one. The caller joins a rollback's panic into the answer
// (physical.answer).
func (db *DB) commit(p *physical) (*delivery, error) {
	if err := db.handle.commit(p); err != nil {
		db.latchFailed(p, err)
		return db.writer.waiting(db), err
	}
	return db.appendDelivery(p.runs), nil
}

// rollback rolls the engine transaction back once; a panic in the
// engine's rollback goes to p.panicked and stays in p.rolled.
func (p *physical) rollback() {
	if p.ended {
		return
	}
	p.ended = true
	if pe := rollbackEngine(p.tx); pe != nil {
		p.rolled = pe
		p.panicked(pe)
	}
}

// answer is err, the answer of the call that owns p, joined with the
// engine rollback's panic if there was one: each owner joins it once, at
// its final answer, and the fence never.
func (p *physical) answer(err error) error {
	if p.rolled != nil {
		return errors.Join(err, p.rolled)
	}
	return err
}

// rollbackEngine calls the engine's Rollback, answering a panic inside it.
func rollbackEngine(tx *bbolt.Tx) *PanicError {
	return enginePanic(catch(func() {
		if rollbackHook != nil {
			_ = rollbackHook(tx.Rollback)
			return
		}
		_ = tx.Rollback()
	}))
}

// enginePanic is pe, a panic the engine raised, with an error Value
// projected by free, so it holds no path; the trace stays.
func enginePanic(pe *PanicError) *PanicError {
	if pe == nil {
		return nil
	}
	if err, ok := pe.Value.(error); ok {
		pe.Value = free(err)
	}
	return pe
}

// errAfterMetaFault is the sync failure Faults.AfterMeta simulates.
var errAfterMetaFault = fmt.Errorf("%w: the sync after the meta write failed (a test fault)", ErrCommitUnknown)

// commit is the commit step for p, whose runs all succeeded, under the
// writer: nil, or an error wrapping ErrCommit or ErrCommitUnknown, each
// recorded in the open's write health with the attempt the faults see. A
// transaction with no engine write rolls back, records nothing and
// answers nil, since bbolt v1.5.1's Tx.Commit syncs the freelist and meta
// pages even when nothing changed (tx.go, commitFreelist); a panic in that
// rollback answers ErrCommit, beside which the caller joins the panic.
func (h *handle) commit(p *physical) error {
	if p.writes == 0 {
		p.rollback()
		if p.rolled != nil {
			return fmt.Errorf("%w: the rollback of a transaction with no write panicked", ErrCommit)
		}
		return nil
	}
	ws := h.ws
	a := ws.attempt(p.runs)
	if ws.faults.BeforeMeta != nil {
		ws.faults.BeforeMeta(a)
	}
	attempted := p.tx.ID()
	recovered, cause := commitEngine(p.tx)
	var err error
	if cause == nil {
		p.ended = true
		if ws.faults.AfterMeta == nil || !ws.faults.AfterMeta(a) {
			ws.health.succeeded()
			return nil
		}
		err = errAfterMetaFault
	} else {
		p.rollback()
		if h.metaCheck(attempted) == commitKnown {
			err = fmt.Errorf("%w: %w", ErrCommit, cause)
			p.interrupted = recovered
		} else {
			err = fmt.Errorf("%w: %w", ErrCommitUnknown, cause)
		}
	}
	ws.health.failed(err)
	return err
}

// commitEngine commits tx, through commitHook when a test set one.
func commitEngine(tx *bbolt.Tx) (recovered bool, err error) {
	if commitHook != nil {
		return guardCommit(func() error { return commitHook(tx.Commit) })
	}
	return guardCommit(tx.Commit)
}

// guardCommit runs commit, recovering a panic inside it: a memory fault
// reading a page answers ErrReadFault, any other panic its *PanicError,
// and a returned error its engineCause. recovered reports that a fault or
// a panic escaped commit.
func guardCommit(commit func() error) (recovered bool, err error) {
	faulted, pe := faultCatch(func() { err = commit() })
	switch {
	case faulted:
		return true, pageFault()
	case pe != nil:
		return true, enginePanic(pe)
	}
	return false, engineCause(err)
}

func pageFault() error { return fmt.Errorf("%w: a memory fault reading a page", ErrReadFault) }

// faultCatch runs f with a memory fault as a panic: faulted reports a
// memory fault reading a page, pe any other panic that ended f.
func faultCatch(f func()) (faulted bool, pe *PanicError) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	if pe = catch(f); pe != nil && isFault(pe.Value) {
		return true, nil
	}
	return false, pe
}

// faultHook, nil outside tests, runs at the start of each guardFault body
// with its site's name.
var faultHook func(site string)

// guardFault runs do, which makes engine calls: a memory fault in it
// answers ErrReadFault, and any other panic goes on to the caller.
func guardFault(site string, do func() error) error {
	var err error
	faulted, pe := faultCatch(func() {
		if faultHook != nil {
			faultHook(site)
		}
		err = do()
	})
	switch {
	case faulted:
		return pageFault()
	case pe != nil:
		panic(pe.Value)
	}
	return err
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
