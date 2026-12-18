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
// runs it holds: the count of engine writes they made, the drift flags
// they wrote and the stamp the first stamping run fixed. last is the
// open's, nil for Create's birth transaction, which no stamp precedes.
type physical struct {
	tx       *bbolt.Tx
	last     *lastStamp
	panicked func(error) // abandons the engine when its rollback does not finish; a DB's also fences the open
	rolled   error       // why: an open answers it, a DB's fence carries it
	flagged  []driftFlag // the tables whose drift flags this transaction wrote, each once
	runs     []*Tx       // the runs that succeeded in this transaction, in join order
	head     head        // the head as the last run reserved it, read once
	stamp    int64
	writes   int
	keep     uint64 // the handle's, which logChange and logMark trim by
	ended    bool
	cleared  bool // a run's Tx.Clear moved buckets into the retired area
	stamped  bool
	headRead bool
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
	return &physical{tx: tx, keep: h.keep, panicked: h.abandon}, nil
}

// abandon marks h's engine abandoned after its rollback did not finish:
// the engine's close would wait forever on the writer lock it left held.
func (h *handle) abandon(error) { h.ws.abandoned.Store(true) }

// beginWrite begins a write transaction of the DB's writer, which the
// caller holds, over the open's last stamp.
func (db *DB) beginWrite() (*physical, error) {
	p, err := db.handle.beginWrite()
	if err != nil {
		return nil, err
	}
	p.last, p.panicked = &db.writer.last, db.rollbackPanicked
	return p, nil
}

// commit is the commit step under the writer for p's runs: the stamp
// record, then the engine commit, then one drift.flagged line per table
// whose flags the commit made durable, the open's last stamp, and the
// commit's delivery appended to the chain, all before the caller releases
// the writer and runs the delivery. A failed or unknown commit logs no
// line, leaves the last stamp unchanged and delivers no run; an unknown
// one latches the fence over its gap delivery.
func (db *DB) commit(p *physical) (*delivery, error) {
	if err := p.writeStamp(); err != nil {
		p.rollback()
		return db.writer.waiting(db), err
	}
	if err := db.handle.commit(p, false); err != nil {
		if errors.Is(err, ErrCommitUnknown) {
			return db.latchUnknown(p.runs, err), err
		}
		return db.writer.waiting(db), err
	}
	for _, f := range p.flagged {
		eventDriftFlagged.log(db.writer.logger, f.table, f.code)
	}
	if p.stamped {
		db.writer.last = lastStamp{ms: p.stamp, ok: true}
	}
	if p.cleared {
		db.startRetired()
	}
	return db.appendDelivery(p.runs), nil
}

// rollback rolls the engine transaction back once; a rollback that did
// not finish goes to p.panicked and stays in p.rolled.
func (p *physical) rollback() {
	if p.ended {
		return
	}
	p.ended = true
	if err := rollbackEngine(p.tx); err != nil {
		p.rolled = err
		p.panicked(err)
	}
}

// answer is err, a failure of p's open, joined with the engine rollback's
// panic if there was one.
func (p *physical) answer(err error) error {
	if p.rolled != nil {
		return errors.Join(err, p.rolled)
	}
	return err
}

// rollbackEngine calls the engine's Rollback, which rereads the freelist
// page of a write transaction: nil, ErrReadFault for a memory fault inside
// it, or the *PanicError of any other panic.
func rollbackEngine(tx *bbolt.Tx) error {
	faulted, pe := faultCatch(func() {
		if rollbackHook != nil {
			_ = rollbackHook(tx.Rollback)
			return
		}
		_ = tx.Rollback()
	})
	if faulted {
		return pageFault()
	}
	if p := enginePanic(pe); p != nil {
		return p
	}
	return nil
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
// rollback answers ErrCommit wrapping its *PanicError.
func (h *handle) commit(p *physical, library bool) error {
	if p.writes == 0 {
		p.rollback()
		if p.rolled != nil {
			return fmt.Errorf("%w: the rollback of a transaction with no write: %w", ErrCommit, p.rolled)
		}
		return nil
	}
	ws := h.ws
	a := ws.attempt(p.runs, library)
	if ws.faults.BeforeMeta != nil {
		ws.faults.BeforeMeta(a)
	}
	attempted := p.tx.ID()
	cause := commitEngine(p.tx)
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
		} else {
			err = fmt.Errorf("%w: %w", ErrCommitUnknown, cause)
		}
	}
	ws.health.failed(err)
	return err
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

// commitEngine commits tx, through commitHook when a test set one.
func commitEngine(tx *bbolt.Tx) error {
	if commitHook != nil {
		return guardCommit(func() error { return commitHook(tx.Commit) })
	}
	return guardCommit(tx.Commit)
}

// guardCommit runs commit, recovering a panic inside it: a memory fault
// reading a page answers ErrReadFault, any other panic its *PanicError,
// and a returned error its engineCause.
func guardCommit(commit func() error) error {
	var err error
	faulted, pe := faultCatch(func() { err = commit() })
	switch {
	case faulted:
		return pageFault()
	case pe != nil:
		return enginePanic(pe)
	}
	return engineCause(err)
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
