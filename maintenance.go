package bolttable

import (
	"errors"
	"strconv"
	"time"
)

// maintenance is one of an open's library goroutines, the retired area's
// deletion or the change log's trim: at most one worker, which runs one
// transaction after another until nothing is left. Its state is guarded
// by the handle's mu, which a drain takes as it begins and fails, so a
// drain and a worker's departure are ordered.
type maintenance struct {
	work     *maintenanceWork
	run      *maintenanceRun // the latest worker's; nil when none started
	retryAt  time.Time       // when the next transaction may begin after a failed one
	end      error           // why the work ended for good, until the next open
	failed   int             // transactions failed in a row
	chunks   int             // the deletion's transactions that reached its test fault, which counts them
	admitted bool            // the open admitted calls, so a worker may start
	worker   bool            // a goroutine holds the slot
	pending  bool            // work is left, or was asked for after the current transaction began
}

// maintenanceWork is what one kind of maintenance does.
type maintenanceWork struct {
	tx       func(*DB, *maintenance) turn // one transaction, under the writer
	stopHook *func(error)                 // a test's hook, which sees why a worker is about to leave
	label    string                       // its holder's
	retries  int                          // failed transactions retried in a row before the work ends
	logs     bool                         // it logs bolttable.retired.retried, .stopped and .deleted
}

// maintenanceRun is one worker's completion.
type maintenanceRun struct {
	done chan struct{} // closed when the worker left
	err  error         // why it left: nil when nothing was left to do
}

// turn is how one transaction of a maintenance worker ended.
type turn struct {
	err   error  // the transaction's failure
	seen  func() // a test's hook for the transaction, run once the writer is released
	rows  int    // the rows it deleted, counted only once it committed
	done  bool   // it committed and nothing is left
	final bool   // err ends the work for good: a simulated crash, or the open's fence
}

// errMaintenanceExit is the end of a worker that left by runtime.Goexit,
// which only a test's hook can call.
var errMaintenanceExit = errors.New("bolttable: a maintenance goroutine exited abnormally")

// startMaintenance asks for m's work: a worker starts unless one runs, the
// open has not admitted calls, the work ended or a drain or close is under
// way.
func (db *DB) startMaintenance(m *maintenance) {
	db.mu.Lock()
	defer db.mu.Unlock()
	m.pending = true
	db.spawnLocked(m)
}

// admitMaintenance lets the open's maintenance start, once the open
// admits calls: the work its open found, and any a Live's OnOpen hook
// asked for.
func (db *DB) admitMaintenance() {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, m := range db.maintenance() {
		m.admitted = true
		db.spawnLocked(m)
	}
}

// resumeMaintenance restarts the work a drain stopped, once that drain
// failed and the handle serves again.
func (db *DB) resumeMaintenance() {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, m := range db.maintenance() {
		db.spawnLocked(m)
	}
}

func (db *DB) maintenance() []*maintenance { return []*maintenance{&db.retired, &db.logTrim} }

// spawnLocked starts m's worker when it may run and none does. The caller
// holds db.mu.
func (db *DB) spawnLocked(m *maintenance) {
	if !m.admitted || m.worker || !m.pending || m.end != nil || db.draining || db.closed {
		return
	}
	m.worker = true
	m.run = &maintenanceRun{done: make(chan struct{})}
	go db.maintain(m, db.holdLocked(HolderMaintenance, m.work.label), m.run)
}

// maintain is m's worker, holding c until it leaves at a transaction
// boundary: when the work ends, a drain or close begins, or nothing is
// left. A failed transaction is retried once retryAt passes, which a
// drain's stop and resume keeps.
func (db *DB) maintain(m *maintenance, c *holder, run *maintenanceRun) {
	left := false
	defer func() {
		if !left {
			db.exited(m, c, run)
		}
	}()
	rows := 0
	for {
		stop, at, ok := db.boundary(m, c, run)
		if !ok {
			left = true
			db.finish(m, run, rows)
			return
		}
		if !db.pauseUntil(at, stop) || !db.writer.acquireUntil(stop) {
			continue
		}
		t, began := db.transact(m)
		if t.seen != nil {
			t.seen()
		}
		if began {
			rows += db.record(m, t)
		}
	}
}

// finish completes run once its worker left: the deletion logs its rows
// when nothing was left, outside every lock and holder.
func (db *DB) finish(m *maintenance, run *maintenanceRun, rows int) {
	if run.err == nil && m.work.logs {
		eventRetiredDeleted.log(db.writer.logger, strconv.Itoa(rows))
	}
	close(run.done)
}

// exited is the departure of m's worker that left by runtime.Goexit: the
// work ends for good, so no drain waits on its holder.
func (db *DB) exited(m *maintenance, c *holder, run *maintenanceRun) {
	db.mu.Lock()
	m.end, run.err, m.worker = errMaintenanceExit, errMaintenanceExit, false
	db.leaveLocked(c)
	db.mu.Unlock()
	close(run.done)
}

// boundary is the worker's decision between transactions, under db.mu:
// leave, with run's answer set and c released in the same step, or go on,
// with the drain's stop channel and the time the next transaction may
// begin.
func (db *DB) boundary(m *maintenance, c *holder, run *maintenanceRun) (stop <-chan struct{}, at time.Time, ok bool) {
	db.mu.Lock()
	leave, why := db.leavesLocked(m)
	if leave && m.work.stopHook != nil && *m.work.stopHook != nil {
		db.mu.Unlock()
		(*m.work.stopHook)(why)
		db.mu.Lock()
		leave, why = db.leavesLocked(m)
	}
	defer db.mu.Unlock()
	if !leave {
		return db.stop, m.retryAt, true
	}
	m.worker, run.err = false, why
	db.leaveLocked(c)
	return nil, time.Time{}, false
}

// leavesLocked answers whether m's worker leaves at a boundary and why: the
// work's end (the open's fence among them), *ClosedError for a drain or
// close, nil when nothing is left. The caller holds db.mu.
func (db *DB) leavesLocked(m *maintenance) (bool, error) {
	if f := db.fenced(); f != nil && m.end == nil {
		m.end = f.err
	}
	switch {
	case m.end != nil:
		return true, m.end
	case db.draining || db.closed:
		return true, closedError(db.name)
	}
	return !m.pending, nil
}

// pauseUntil waits until at, answering false when a drain begins or the
// open is fenced first.
func (db *DB) pauseUntil(at time.Time, stop <-chan struct{}) bool {
	wait := time.Until(at)
	if wait <= 0 {
		return true
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-stop:
	case <-db.ws.fenced:
	}
	return false
}

// transact runs one transaction of m under the writer, which the caller
// took: none when a drain or close began or the open was fenced while the
// worker waited, else the transaction, which takes the pending work it
// finds.
func (db *DB) transact(m *maintenance) (t turn, began bool) {
	defer db.writer.release()
	db.mu.Lock()
	refused := db.draining || db.closed || db.fenced() != nil
	if !refused {
		m.pending = false
	}
	db.mu.Unlock()
	if refused {
		return turn{}, false
	}
	t = m.work.tx(db, m)
	if t.err != nil && db.fenced() != nil {
		t.final = true
	}
	return t, true
}

// record keeps what one transaction of m left and answers the rows it
// deleted: a commit clears the failures and leaves work pending unless
// nothing is left; a failure ends the work when it is final or the retries
// are spent, else schedules the retry.
func (db *DB) record(m *maintenance, t turn) int {
	db.mu.Lock()
	ended := false
	switch {
	case t.err == nil:
		m.failed, m.retryAt = 0, time.Time{}
		m.pending = m.pending || !t.done
	case t.final:
		m.end = t.err
	case m.failed == m.work.retries:
		m.end, ended = t.err, true
	default:
		m.failed++
		m.retryAt = time.Now().Add(retiredRetryWait)
		m.pending = true
	}
	db.mu.Unlock()
	switch {
	case !m.work.logs || t.err == nil || t.final:
	case ended:
		eventRetiredStopped.log(db.writer.logger, errorType(t.err))
	default:
		eventRetiredRetried.log(db.writer.logger, errorType(t.err))
	}
	if t.err != nil {
		return 0
	}
	return t.rows
}
