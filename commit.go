package bolttable

import (
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"slices"
	"sync"

	"go.etcd.io/bbolt"
)

// All runs in a physical transaction share the first stamp they request.
// A nil last means there is no previous stamp state, as during Create.
type physical struct {
	tx       *bbolt.Tx
	last     *lastStamp
	panicked func(*physical, *PanicError)
	rolled   *PanicError
	incident *PanicError // in-step rollback failure for DB.fence
	out      *delivery
	res      commitResult
	flagged  []driftFlag
	runs     []*Tx // the runs that succeeded in this transaction, in join order
	head     head
	stamp    int64
	writes   int
	keep     uint64 // change-log retention in revisions
	ended    bool   // prevents a second rollback or rollback after a successful Commit
	inStep   bool   // a DB's commit step runs, until its placement
	cleared  bool   // starts retired-bucket deletion when the clear settles
	stamped  bool
	headRead bool
}

type commitState uint8

const (
	commitNone     commitState = iota // initial state, with rollback still available
	commitInFlight                    // the engine attempt runs, or failed and is not yet placed
	commitEngineOK
	commitNoWrite // no engine write: rolled back
	commitDone
	commitRejected    // no commit: pre-Commit failure or predecessor meta
	commitInterrupted // commit ruled out after a fault or panic, with the open fenced
	commitUnknown     // the outcome is unknown, so it may be on disk; the open is fenced
)

type commitResult struct {
	err   error
	state commitState
}

func (r commitResult) fences() bool { return r.state == commitInterrupted || r.state == commitUnknown }

func (r commitResult) code() string {
	if r.state == commitInterrupted {
		return "commit_interrupted"
	}
	return "commit_unknown"
}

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

// An abandoned engine can still hold its writer lock, so beginWrite
// refuses to start another transaction.
var errAbandoned = errors.New("the engine's rollback panicked or ended its goroutine")

// Defer rollback before txIDHook so a hook panic or Goexit still
// attempts to release the engine writer lock.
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

// Abandon after a rollback panic or Goexit so close can skip the engine
// while its writer lock may still be held.
func (ws *writeState) abandon() { ws.abandoned.Store(true) }

func (ws *writeState) abandonOnRollback(*PanicError, bool) { ws.abandon() }

func (ws *writeState) abandonTx(*physical, *PanicError) { ws.abandon() }

// The caller holds the writer, which owns the last stamp.
func (db *DB) beginWrite() (*physical, error) {
	p, err := db.handle.beginWrite(db.rollbackPanicked)
	if err != nil {
		return nil, err
	}
	p.last = &db.writer.last
	return p, nil
}

// Hold the writer through the attempt and delivery hand-off. Publish
// before drift logging so cleanup can still claim the delivery if the
// logger exits.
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
	// Defer place before writing the stamp so every exit rolls back as
	// needed and publishes the delivery and any fence.
	defer db.place(p, library)
	if err := p.writeStamp(); err != nil {
		p.res = commitResult{state: commitRejected, err: err}
		return
	}
	db.handle.commit(p, library)
}

// The writer stays held through rollback and publication. Defer
// publication so a rollback panic or Goexit cannot skip it.
func (db *DB) place(p *physical, library bool) {
	defer db.publish(p, library)
	p.rollback()
}

// Defer fencing once the delivery barrier is set so a refused writer
// waits for any gap even if latchHook exits.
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

// fence publishes p's one fence over delivered, its cause a rollback
// incident's, which drops an interrupted or unknown commit's own, else
// that commit's.
func (db *DB) fence(p *physical, library bool, delivered <-chan struct{}) {
	switch own := p.res.fences(); {
	case p.incident != nil:
		dropped := ""
		if own {
			dropped = p.res.code()
		}
		db.latch(p.incident, nil, delivered, dropped)
	case own:
		var labels []string
		if !library {
			labels = runLabels(p.runs)
		}
		db.latch(p.res.err, labels, delivered, "")
	}
}

// Settle under the writer so the next write sees any new stamp and
// queues its delivery after this transaction's.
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

var errCommitCut = fmt.Errorf("%w: the commit step ended before its outcome was known", ErrCommitUnknown)

var errNoWriteRollback = fmt.Errorf("%w: the rollback of a transaction with no write panicked or ended its goroutine", ErrCommit)

// Mark the transaction ended before rollbackEngine so a panic or Goexit
// cannot make outer cleanup roll it back again.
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

// Join the rollback panic once, in the owning call's final answer. The
// fence receives its cause through the rollback path.
func (p *physical) answer(err error) error {
	if p.rolled != nil {
		return errors.Join(err, p.rolled)
	}
	return err
}

// A returning hook can skip or repeat its call, so wrap Rollback in
// sync.OnceValue and call it after the hook. Report a panic or Goexit
// before outer cleanup can touch the possibly locked engine.
func rollbackEngine(tx *bbolt.Tx, abandon func(pe *PanicError, exited bool)) *PanicError {
	returned := false
	defer func() {
		if !returned {
			abandon(recoveredPanic(Goexit{}), true)
		}
	}()
	pe := enginePanic(catch(func() {
		rollback := sync.OnceValue(tx.Rollback)
		if rollbackHook != nil {
			_ = rollbackHook(rollback)
		}
		_ = rollback()
	}))
	returned = true
	if pe != nil {
		abandon(pe, false)
	}
	return pe
}

// Project error payloads through free to strip foreign text. It can keep
// library errors whole. The trace and non-error values come from capture.
func enginePanic(pe *PanicError) *PanicError {
	if pe == nil {
		return nil
	}
	if err, ok := pe.Value.(error); ok {
		pe.Value = free(err)
	}
	return pe
}

var errHookNoCommit = errors.New("the commit hook answered without the engine's commit")

var errAfterMetaFault = fmt.Errorf("%w: the sync after the meta write failed (a test fault)", ErrCommitUnknown)

// Exclude other writers through classification so metaBefore can use
// the predecessor as proof. Roll back a no-write transaction because
// bbolt v1.5.1 Commit still writes the freelist and meta pages.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/tx.go
func (h *handle) commit(p *physical, library bool) {
	if p.writes == 0 {
		p.res = commitResult{state: commitRejected, err: errNoWriteRollback}
		p.rollback()
		if p.rolled == nil {
			p.res = commitResult{state: commitNoWrite}
		}
		return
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
		p.res = commitResult{state: commitUnknown, err: errAfterMetaFault}
	case cause == nil:
		p.res.state = commitDone
	default:
		p.rollback()
		switch {
		case !metaBefore(h.engine, attempted):
			p.res = commitResult{state: commitUnknown, err: fmt.Errorf("%w: %w", ErrCommitUnknown, cause)}
		case recovered:
			p.res = commitResult{state: commitInterrupted, err: fmt.Errorf("%w: %w", ErrCommit, cause)}
		default:
			p.res = commitResult{state: commitRejected, err: fmt.Errorf("%w: %w", ErrCommit, cause)}
		}
	}
}

// Resolve transient outcomes before publication and record write health.
// commitInFlight becomes unknown and commitEngineOK becomes done.
func (ws *writeState) recorded(r *commitResult) {
	switch r.state {
	case commitInFlight:
		*r = commitResult{state: commitUnknown, err: errCommitCut}
	case commitEngineOK:
		r.state = commitDone
	}
	if r.err != nil {
		ws.health.failed(r.err)
		return
	}
	ws.health.succeeded()
}

type driftFlag struct{ table, code string }

// Record each table once so DB.commit logs one event for its drift flags.
func (p *physical) flag(table, code string) {
	if !slices.ContainsFunc(p.flagged, func(f driftFlag) bool { return f.table == table }) {
		p.flagged = append(p.flagged, driftFlag{table: table, code: code})
	}
}

// Record engine success before returning to the hook. Reset the state
// before inspecting a failure so Goexit there leaves the attempt in
// flight for recorded to classify as unknown.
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

// Restore the goroutine's fault mode after f so the override stays local.
func faultCatch(f func()) (faulted bool, pe *PanicError) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	if pe = catch(f); pe != nil && isFault(pe.Value) {
		return true, nil
	}
	return false, pe
}

var faultHook func(site string)

// A callback's memory-fault panic becomes ErrReadFault if it reaches this
// guard.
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

// Match the address-bearing runtime error interface used for fault
// panics. See https://pkg.go.dev/runtime/debug#SetPanicOnFault.
func isFault(v any) bool {
	_, ok := v.(interface {
		runtime.Error
		Addr() uintptr
	})
	return ok
}
