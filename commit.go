package bolttable

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// physical is one engine write transaction and what it keeps across the
// runs it holds: the count of engine writes they made, the drift flags
// they wrote and the stamp the first stamping run fixed. last is the
// open's, nil for Create's birth transaction, which no stamp precedes.
type physical struct {
	tx       *bbolt.Tx
	last     *lastStamp
	panicked func(*PanicError) // abandons the engine when its rollback panics; a DB's also fences the open
	rolled   *PanicError       // that panic: the call that owns p answers it, a DB's fence carries it
	out      *delivery         // the delivery the commit step appended; its owner runs it once, even on an abnormal exit
	flagged  []driftFlag       // the tables whose drift flags this transaction wrote, each once
	runs     []*Tx             // the runs that succeeded in this transaction, in join order
	head     head              // the head as the last run reserved it, read once
	stamp    int64
	writes   int
	keep     uint64 // the handle's, which logChange and logMark trim by
	ended    bool
	// interrupted: a fault or a panic ended the engine's Commit, which the
	// meta check read as not committed; unknown: the Commit's outcome is
	// unknown, so it may be on disk.
	interrupted bool
	unknown     bool
	committed   bool // the engine's Commit succeeded
	ran         bool // out's owner ran it or handed it on
	cleared     bool // a run's Tx.Clear moved buckets into the retired area
	stamped     bool
	headRead    bool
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

// beginWrite begins an engine write transaction whose rollback panic goes
// to panicked; the caller holds the writer. A test's ID observer that ends
// the goroutine rolls it back.
func (h *handle) beginWrite(panicked func(*PanicError)) (*physical, error) {
	if h.ws.abandoned.Load() {
		return nil, h.beginFailure("begin a write transaction", errAbandoned)
	}
	tx, err := h.begin(true)
	if err != nil {
		return nil, h.beginFailure("begin a write transaction", err)
	}
	p := &physical{tx: tx, keep: h.keep, panicked: panicked}
	if txIDHook != nil {
		observed := false
		defer func() {
			if !observed {
				p.rollback()
			}
		}()
		txIDHook(tx.ID())
		observed = true
	}
	return p, nil
}

// abandon marks the engine abandoned after its rollback panicked or ended
// the goroutine: the engine's close would wait forever on the writer lock
// the rollback left held.
func (ws *writeState) abandon(*PanicError) { ws.abandoned.Store(true) }

// beginWrite begins a write transaction of the DB's writer, which the
// caller holds, over the open's last stamp.
func (db *DB) beginWrite() (*physical, error) {
	p, err := db.handle.beginWrite(db.rollbackPanicked)
	if err != nil {
		return nil, err
	}
	p.last = &db.writer.last
	return p, nil
}

// commit is the commit step under the writer for p's runs: the stamp
// record, the engine commit, then settle, then one drift.flagged line per
// table whose flags the commit made durable, all before the caller
// releases the writer and runs the delivery. A failed or unknown commit
// logs no line, leaves the last stamp unchanged and delivers no run;
// latchFailed fences the open after an unknown or interrupted one. The
// caller joins a rollback's panic into the answer (physical.answer).
func (db *DB) commit(p *physical) (*delivery, error) {
	if err := p.writeStamp(); err != nil {
		p.rollback()
		return db.writer.waiting(db), err
	}
	if err := db.handle.commit(p, false); err != nil {
		if d := db.latchFailed(p, err); d != nil {
			return d, err
		}
		return db.writer.waiting(db), err
	}
	d := db.settle(p)
	for _, f := range p.flagged {
		eventDriftFlagged.log(db.writer.logger, f.table, f.code)
	}
	return d, nil
}

// settle is a successful commit's state under the writer: the open's last
// stamp, the retired area's deletion asked for, and the commit's delivery
// appended as p.out. It makes no call that can end the goroutine, so the
// commit step's outcome is fixed before its first one.
func (db *DB) settle(p *physical) *delivery {
	if p.stamped {
		db.writer.last = lastStamp{ms: p.stamp, ok: true}
	}
	if p.cleared {
		db.startMaintenance(&db.retired)
	}
	p.out = db.appendDelivery(p.runs)
	return p.out
}

// cleanUp is the clean-up of p's owner on its way out, under the writer:
// p rolled back unless its engine commit succeeded, and a commit cut
// before it settled (a Faults.AfterMeta that ended the goroutine) settled.
// It answers the delivery the owner has not run, nil for none, for the
// owner to run once it releases the writer.
func (db *DB) cleanUp(p *physical) *delivery {
	p.rollback()
	if p.committed && p.out == nil {
		db.settle(p)
	}
	if p.out == nil || p.ran {
		return nil
	}
	p.ran = true
	return p.out
}

// rollback rolls the engine transaction back once; a panic in the
// engine's rollback stays in p.rolled, then goes to p.panicked, as a
// rollback that ends the goroutine does.
func (p *physical) rollback() {
	if p.ended {
		return
	}
	p.ended = true
	_ = rollbackEngine(p.tx, func(pe *PanicError) {
		if _, exit := pe.Value.(Goexit); !exit {
			p.rolled = pe
		}
		p.panicked(pe)
	})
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
// Either a panic or a Goexit there may leave the engine's writer lock
// held, so it first goes to abandon: a Goexit's report before the
// goroutine unwinds past this call, so every owner's clean-up sees the
// engine abandoned.
func rollbackEngine(tx *bbolt.Tx, abandon func(*PanicError)) *PanicError {
	returned := false
	defer func() {
		if !returned {
			abandon(recoveredPanic(Goexit{}))
		}
	}()
	pe := enginePanic(catch(func() {
		if rollbackHook != nil {
			_ = rollbackHook(tx.Rollback)
			return
		}
		_ = tx.Rollback()
	}))
	returned = true
	if pe != nil {
		abandon(pe)
	}
	return pe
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
// writer: nil, or an error wrapping ErrCommit or ErrCommitUnknown recorded
// in the write health. A transaction with no engine write rolls back and
// answers nil, since bbolt v1.5.1's Tx.Commit syncs the freelist and meta
// pages even when nothing changed (tx.go, commitFreelist); a panic in
// that rollback answers ErrCommit, beside which the caller joins the
// panic.
func (h *handle) commit(p *physical, library bool) error {
	if p.writes == 0 {
		p.rollback()
		if p.rolled != nil {
			return fmt.Errorf("%w: the rollback of a transaction with no write panicked", ErrCommit)
		}
		return nil
	}
	ws := h.ws
	a := ws.attempt(p.runs, library)
	if ws.faults.BeforeMeta != nil {
		ws.faults.BeforeMeta(a)
	}
	attempted := p.tx.ID()
	recovered, cause := commitEngine(p.tx)
	var err error
	if cause == nil {
		p.ended, p.committed = true, true
		if !ws.afterMeta(a) {
			ws.health.succeeded()
			return nil
		}
		err = errAfterMetaFault
		p.unknown = true
	} else {
		p.rollback()
		if h.metaCheck(attempted) == commitKnown {
			err = fmt.Errorf("%w: %w", ErrCommit, cause)
			p.interrupted = recovered
		} else {
			err = fmt.Errorf("%w: %w", ErrCommitUnknown, cause)
			p.unknown = true
		}
	}
	ws.health.failed(err)
	return err
}

// afterMeta asks Faults.AfterMeta about a commit the engine made. A hook
// that ends the goroutine leaves the commit standing, recorded as
// succeeded, which its owner's clean-up settles (DB.cleanUp).
func (ws *writeState) afterMeta(a seam.Commit) bool {
	if ws.faults.AfterMeta == nil {
		return false
	}
	answered := false
	defer func() {
		if !answered {
			ws.health.succeeded()
		}
	}()
	unknown := ws.faults.AfterMeta(a)
	answered = true
	return unknown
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
