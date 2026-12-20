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
	panicked func(*physical, *PanicError) // abandons the engine when its rollback panics or ends the goroutine; a DB's also fences the open
	rolled   *PanicError                  // that panic: the call that owns p answers it, a DB's fence carries it
	incident *PanicError                  // a rollback's panic or Goexit inside the commit step, which the step's placement fences
	out      *delivery                    // the delivery the commit step prepared, taken once by its owner (handOff)
	flagged  []driftFlag                  // the tables whose drift flags this transaction wrote, each once
	runs     []*Tx                        // the runs that succeeded in this transaction, in join order
	head     head                         // the head as the last run reserved it, read once
	res      commitResult                 // the commit step's result
	stamp    int64
	writes   int
	keep     uint64 // the handle's, which logChange and logMark trim by
	ended    bool   // the engine transaction is over: rolled back, or committed by the engine
	inStep   bool   // a DB's commit step runs, until its placement
	cleared  bool   // a run's Tx.Clear moved buckets into the retired area
	stamped  bool
	headRead bool
}

// commitState is where one engine write transaction's commit stands.
// commitInFlight and commitEngineOK are the attempt's own, which an exit
// can leave: the attempt's deferred step makes them unknown and done.
type commitState uint8

const (
	commitNone        commitState = iota // no engine Commit attempted: the transaction ends by rollback
	commitInFlight                       // the engine attempt runs, or failed and is not yet placed
	commitEngineOK                       // the engine's own Commit returned nil, and nothing failed since
	commitNoWrite                        // no engine write: rolled back
	commitDone                           // committed
	commitRejected                       // not committed: the stamp write failed, the no-write rollback did not return, or the meta check placed the failure before the meta write
	commitInterrupted                    // not committed after a fault or a panic inside the engine's Commit; the open is fenced
	commitUnknown                        // the outcome is unknown, so it may be on disk; the open is fenced
)

// commitResult is the commit step's result: its state and the answer to
// its calls, nil for commitNoWrite and commitDone.
type commitResult struct {
	state commitState
	err   error
}

// fences reports whether r fences the open.
func (r commitResult) fences() bool { return r.state == commitInterrupted || r.state == commitUnknown }

// Test seams, nil outside tests: txIDHook sees the ID of every engine
// write transaction a writer begins, commitHook runs every engine Commit
// of a handle's transactions, Create's birth and the layout rewrite, and
// rollbackHook every engine Rollback of a write transaction, each given
// the engine's own.
var (
	txIDHook     func(id int)
	commitHook   func(commit func() error) error
	rollbackHook func(rollback func() error) error
)

// errAbandoned is the begin refused on an abandoned engine, whose writer
// lock a rollback that panicked or ended its goroutine still holds.
var errAbandoned = errors.New("the engine's rollback panicked or ended its goroutine")

// beginWrite begins an engine write transaction whose rollback panic goes
// to panicked; the caller holds the writer. A test's ID observer that ends
// the goroutine rolls it back.
func (h *handle) beginWrite(panicked func(*physical, *PanicError)) (*physical, error) {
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

func (ws *writeState) abandonOnRollback(pe *PanicError, _ bool) { ws.abandon(pe) }

func (ws *writeState) abandonTx(_ *physical, pe *PanicError) { ws.abandon(pe) }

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

// commit is the commit step under the writer for p's runs, library marking
// a commit of the library's own: the stamp, the engine attempt
// (handle.commit), then the placement (DB.place), which runs once on
// every way out of the step. It answers the delivery the caller now owns,
// nil for a library commit, and the commit's answer; the drift.flagged
// lines come after the placement, so one that ends the goroutine leaves
// the delivery to the owner's clean-up. The caller joins a rollback's
// panic into the answer (physical.answer).
func (db *DB) commit(p *physical, library bool) (*delivery, error) {
	db.attempt(p, library)
	if p.res.state == commitDone {
		for _, f := range p.flagged {
			eventDriftFlagged.log(db.writer.logger, f.table, f.code)
		}
	}
	return p.handOff(), p.res.err
}

func (db *DB) attempt(p *physical, library bool) {
	p.inStep = true
	defer db.place(p, library)
	if err := p.writeStamp(); err != nil {
		p.res = commitResult{commitRejected, err}
		return
	}
	_ = db.handle.commit(p, library)
}

// place is the commit step's placement under the writer: the engine
// transaction rolled back unless it is over, then the publication,
// deferred so an exit in that rollback still publishes.
func (db *DB) place(p *physical, library bool) {
	defer db.publish(p, library)
	p.rollback()
}

// publish acts on p's result. An app commit's delivery is prepared as
// p.out: its runs' callbacks for a commit with no failure, an unknown
// commit's gap, or else a delivery that only waits for the chain's last;
// a library commit delivers nothing. Then the fences over the barrier a
// refused writer waits for: a rollback incident's first, so its cause
// wins, then an interrupted or unknown commit's. It runs no app code, and
// the latch's log line and test hooks come after the fence they follow.
func (db *DB) publish(p *physical, library bool) {
	p.inStep = false
	delivered := db.writer.tail
	switch r := p.res; {
	case library, r.state == commitNone:
	case r.err == nil:
		db.settle(p)
	case r.state == commitUnknown:
		p.out = db.appendGap(p.runs)
		delivered = p.out.done
	default:
		p.out = db.writer.waiting(db)
	}
	defer db.fence(p, library, delivered)
	if latchHook != nil && p.out != nil && p.res.state == commitUnknown {
		latchHook(2)
	}
}

// fence publishes p's fences over delivered.
func (db *DB) fence(p *physical, library bool, delivered <-chan struct{}) {
	var labels []string
	if !library {
		labels = runLabels(p.runs)
	}
	if p.incident != nil {
		db.latch(p.incident, "rollback_panic", nil, delivered)
	}
	switch p.res.state {
	case commitInterrupted:
		db.latch(p.res.err, "commit_interrupted", labels, delivered)
	case commitUnknown:
		db.latch(p.res.err, "commit_unknown", labels, delivered)
	}
}

// settle is a committed app transaction's state under the writer: the
// open's last stamp, the retired area's deletion asked for, and the
// delivery of its runs appended as p.out.
func (db *DB) settle(p *physical) {
	if p.stamped {
		db.writer.last = lastStamp{ms: p.stamp, ok: true}
	}
	if p.cleared {
		db.startMaintenance(&db.retired)
	}
	p.out = db.appendDelivery(p.runs)
}

// handOff answers the delivery the commit step prepared and clears it, so
// one owner takes it: the step's caller on its return, or its clean-up
// after an exit, which runs it once the writer is released.
func (p *physical) handOff() *delivery {
	if p == nil {
		return nil
	}
	d := p.out
	p.out = nil
	return d
}

// errCommitCut answers the calls of a commit whose attempt ended its
// goroutine before the outcome was placed.
var errCommitCut = fmt.Errorf("%w: the commit step ended before its outcome was known", ErrCommitUnknown)

// errNoWriteRollback answers the calls of a transaction with no write
// whose rollback panicked or ended its goroutine.
var errNoWriteRollback = fmt.Errorf("%w: the rollback of a transaction with no write panicked or ended its goroutine", ErrCommit)

// rollback rolls the engine transaction back once; a panic in the
// engine's rollback stays in p.rolled, then goes to p.panicked, as a
// rollback that ends the goroutine does; inside a DB's commit step it is
// also the step's incident.
func (p *physical) rollback() {
	if p.ended {
		return
	}
	p.ended = true
	_ = rollbackEngine(p.tx, func(pe *PanicError, exited bool) {
		if !exited {
			p.rolled = pe
		}
		p.panicked(p, pe)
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

// rollbackEngine calls the engine's Rollback through rollbackHook when a
// test set one, and itself when that hook returned without calling it, so
// a returning hook never leaves the engine's writer lock held; it answers
// a panic inside it. Either a panic or a Goexit there may leave the lock
// held, so it first goes to abandon, exited telling the two apart: a
// Goexit's report before the goroutine unwinds past this call, so every
// owner's clean-up sees the engine abandoned.
func rollbackEngine(tx *bbolt.Tx, abandon func(pe *PanicError, exited bool)) *PanicError {
	returned := false
	defer func() {
		if !returned {
			abandon(recoveredPanic(Goexit{}), true)
		}
	}()
	pe := enginePanic(catch(func() {
		ran := false
		rollback := func() error {
			ran = true
			return tx.Rollback()
		}
		if rollbackHook != nil {
			_ = rollbackHook(rollback)
		}
		if !ran {
			_ = rollback()
		}
	}))
	returned = true
	if pe != nil {
		abandon(pe, false)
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

// errHookNoCommit is the failure of a test's commit hook that answered nil
// without the engine's Commit succeeding.
var errHookNoCommit = errors.New("the commit hook answered without the engine's commit")

// errAfterMetaFault is the sync failure Faults.AfterMeta simulates.
var errAfterMetaFault = fmt.Errorf("%w: the sync after the meta write failed (a test fault)", ErrCommitUnknown)

// commit is the engine attempt of the commit step for p, whose runs all
// succeeded, under the writer, library marking a commit of the library's
// own: p.res placed on every way out, and the write health recorded once
// for each engine attempt (writeState.recorded). With no engine write it
// rolls back and answers nil, since bbolt v1.5.1's Tx.Commit syncs the
// freelist and meta pages even then (tx.go, commitFreelist).
func (h *handle) commit(p *physical, library bool) error {
	if p.writes == 0 {
		p.res = commitResult{commitRejected, errNoWriteRollback}
		p.rollback()
		if p.rolled == nil {
			p.res = commitResult{state: commitNoWrite}
		}
		return p.res.err
	}
	ws := h.ws
	a := ws.attempt(p.runs, library)
	if ws.faults.BeforeMeta != nil {
		ws.faults.BeforeMeta(a)
	}
	attempted := p.tx.ID()
	defer ws.recorded(&p.res)
	recovered, cause := commitEngine(p.tx, commitHook, &p.res.state, &p.ended)
	switch {
	case cause == nil && ws.faults.AfterMeta != nil && ws.faults.AfterMeta(a):
		p.res = commitResult{commitUnknown, errAfterMetaFault}
	case cause == nil:
		p.res.state = commitDone
	default:
		p.rollback()
		switch {
		case !h.metaBefore(attempted):
			p.res = commitResult{commitUnknown, fmt.Errorf("%w: %w", ErrCommitUnknown, cause)}
		case recovered:
			p.res = commitResult{commitInterrupted, fmt.Errorf("%w: %w", ErrCommit, cause)}
		default:
			p.res = commitResult{commitRejected, fmt.Errorf("%w: %w", ErrCommit, cause)}
		}
	}
	return p.res.err
}

// recorded ends an engine attempt whose result is r, deferred so it runs
// on every way out: an attempt an exit left in flight is an unknown
// commit (errCommitCut), one the engine committed is done; then the
// write health records it.
func (ws *writeState) recorded(r *commitResult) {
	switch r.state {
	case commitInFlight:
		*r = commitResult{commitUnknown, errCommitCut}
	case commitEngineOK:
		r.state = commitDone
	}
	if r.err != nil {
		ws.health.failed(r.err)
		return
	}
	ws.health.succeeded()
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

// commitEngine commits tx through hook, nil for none, keeping *st current
// so an exit anywhere leaves it readable: in flight from the call,
// commitEngineOK once the engine's own Commit returns nil (*ended set
// then), in flight again once a failure returns or escapes, before the
// failure is read, since reading an error or a panic value runs its
// methods. A hook's nil when the engine did not commit is
// errHookNoCommit. recovered reports a fault or a panic in the call: a
// memory fault reading a page answers ErrReadFault, any other panic its
// *PanicError, and a returned error its engineCause.
func commitEngine(tx *bbolt.Tx, hook func(func() error) error, st *commitState, ended *bool) (recovered bool, cause error) {
	*st = commitInFlight
	commit := func() error {
		err := tx.Commit()
		if err == nil {
			*ended, *st = true, commitEngineOK
		}
		return err
	}
	var err error
	faulted, pe := faultCatch(func() {
		if hook == nil {
			err = commit()
			return
		}
		err = hook(commit)
	})
	if !faulted && pe == nil && err == nil && *st == commitEngineOK {
		return false, nil
	}
	*st = commitInFlight
	switch {
	case faulted:
		return true, pageFault()
	case pe != nil:
		return true, enginePanic(pe)
	case err != nil:
		return false, engineCause(err)
	}
	return false, errHookNoCommit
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
