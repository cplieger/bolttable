package bolttable

import (
	"errors"
	"strconv"
	"time"
)

// Each maintenance job has at most one worker. db.mu guards scheduling
// and orders transaction admission against drains.
type maintenance struct {
	work     *maintenanceWork
	run      *maintenanceRun // the latest worker's; nil when none started
	retryAt  time.Time
	end      error // why the work ended for good, until the next open
	failed   int
	chunks   int  // attempts at the retired-chunk fault, under the writer
	admitted bool // the open admitted calls, so a worker may start
	worker   bool // a goroutine holds the slot, until its last log line
	pending  bool // work remains or arrived during the current turn
}

type maintenanceWork struct {
	tx       func(*DB, *maintenance) turn // one transaction, under the writer
	stopHook *func(error)
	label    string
	retries  int // consecutive retries before stopping
	logs     bool
}

type maintenanceRun struct {
	done chan struct{}
	err  error // why it left: nil when nothing was left to do
}

type turn struct {
	err   error
	seen  func() // a test's hook for the transaction, run once the writer is released
	rows  int    // attempted removals, counted on success
	done  bool   // it committed and nothing is left
	final bool   // err ends the work for good: a simulated crash, or the open's fence
}

// errMaintenanceExit is the end of a worker that left abnormally, by a
// runtime.Goexit in a test's hook or in the app's log handler.
var errMaintenanceExit = errors.New("bolttable: a maintenance goroutine exited abnormally")

func (db *DB) startMaintenance(m *maintenance) {
	db.mu.Lock()
	defer db.mu.Unlock()
	m.pending = true
	db.spawnLocked(m)
}

// Delay maintenance until the open admits calls, including work queued
// by OnOpen hooks.
func (db *DB) admitMaintenance() {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, m := range db.maintenance() {
		m.admitted = true
		db.spawnLocked(m)
	}
}

// Reset the drain state first or spawnLocked will refuse to start work.
func (db *DB) resumeMaintenance() {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, m := range db.maintenance() {
		db.spawnLocked(m)
	}
}

func (db *DB) maintenance() []*maintenance { return []*maintenance{&db.retired, &db.logTrim} }

// The caller holds db.mu to serialize the worker check and start.
func (db *DB) spawnLocked(m *maintenance) {
	if !m.admitted || m.worker || !m.pending || m.end != nil || db.draining || db.closed || db.fenced() != nil {
		return
	}
	m.worker = true
	m.run = &maintenanceRun{done: make(chan struct{})}
	go db.maintain(m, m.run)
}

// A worker holds its slot through logging. Only its transactions hold
// up a drain. Stopping for a drain preserves retryAt for the restart.
func (db *DB) maintain(m *maintenance, run *maintenanceRun) {
	why := errMaintenanceExit
	defer func() { db.depart(m, run, why) }()
	rows := 0
	for {
		stop, at, leave, err := db.boundary(m)
		if leave {
			if err == nil && m.work.logs {
				eventRetiredDeleted.log(db.writer.logger, strconv.Itoa(rows))
			}
			why = err
			return
		}
		if !db.pauseUntil(at, stop) || !db.writer.acquireUntil(stop, db.ws.fenced) {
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

// Defer depart so an abnormal exit finishes the run and ends the job.
// Release the slot under db.mu so a normal exit can hand off new work.
func (db *DB) depart(m *maintenance, run *maintenanceRun, why error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if errors.Is(why, errMaintenanceExit) {
		m.end = why
	}
	m.worker, run.err = false, why
	close(run.done)
	db.spawnLocked(m)
}

// Run the stop hook outside db.mu, then recheck under the lock because
// the drain or pending work may have changed.
func (db *DB) boundary(m *maintenance) (stop <-chan struct{}, at time.Time, leave bool, why error) {
	db.mu.Lock()
	leave, why = db.leavesLocked(m)
	if leave && m.work.stopHook != nil && *m.work.stopHook != nil {
		db.mu.Unlock()
		(*m.work.stopHook)(why)
		db.mu.Lock()
		leave, why = db.leavesLocked(m)
	}
	defer db.mu.Unlock()
	if leave {
		return nil, time.Time{}, true, why
	}
	return db.stop, m.retryAt, false, nil
}

// The caller holds db.mu. A recorded terminal error takes precedence.
// With no work pending, a drain or fence leaves the result successful.
func (db *DB) leavesLocked(m *maintenance) (bool, error) {
	switch f := db.fenced(); {
	case m.end != nil:
		return true, m.end
	case !m.pending:
		return true, nil
	case f != nil:
		m.end = f.err
		return true, m.end
	case db.draining || db.closed:
		return true, closedError(db.name)
	}
	return false, nil
}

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

// The caller holds the writer. Register the holder in the same db.mu
// critical section as the state check so a drain cannot miss a newly
// starting transaction.
func (db *DB) transact(m *maintenance) (t turn, began bool) {
	db.mu.Lock()
	var c *holder
	if !db.draining && !db.closed && db.fenced() == nil {
		m.pending = false
		c = db.holdLocked(HolderMaintenance, m.work.label)
	}
	db.mu.Unlock()
	if c == nil {
		db.writer.release()
		return turn{}, false
	}
	defer db.leave(c)
	defer db.writer.release()
	t = m.work.tx(db, m)
	if t.err != nil && db.fenced() != nil {
		t.final = true
	}
	return t, true
}

// Preserve pending because a clear can queue new work after the writer
// is released.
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
