package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// txDoneCase is one arm of TestTxUseAfterReturn: a call made on a Tx and
// the ReadTx of a View, both kept past their function. A unit that adds a
// call taking a transaction appends its arm from its own test file's init
// function.
type txDoneCase struct {
	call func(f *fixture, tx *bolttable.Tx, r *bolttable.ReadTx) error
	name string
}

var txDoneCases = []txDoneCase{
	{name: "Tx.SetOp", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		return tx.SetOp(bolttable.Op{Now: time.Now()})
	}},
	{name: "Tx.Stamp", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		_, err := tx.Stamp()
		return err
	}},
	{name: "ReadTx.StampHead", call: func(_ *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
		_, _, err := r.StampHead()
		return err
	}},
	{name: "Tx.Read().StampHead", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		_, _, err := tx.Read().StampHead()
		return err
	}},
	{name: "ReadTx.Declarations", call: func(_ *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
		_, err := r.Declarations()
		return err
	}},
	{name: "Put", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		return f.users.Put(tx, 7, &user{Name: "late"})
	}},
	{name: "Insert", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		return f.users.Insert(tx, 7, &user{Name: "late"})
	}},
	{name: "UpdateExisting", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		return f.users.UpdateExisting(tx, 1, &user{Name: "late"})
	}},
	{name: "Delete", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		_, err := f.users.Delete(tx, 1)
		return err
	}},
	{name: "Counter.Total through Tx.Read", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
		_, err := f.count.Total(tx.Read())
		return err
	}},
	{name: "Counter.Total", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
		_, err := f.count.Total(r)
		return err
	}},
}

func TestTxUseAfterReturn(t *testing.T) {
	for _, c := range txDoneCases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			mustPut(t, f, 1, user{Name: "a"})
			var kept *bolttable.Tx
			var keptRead *bolttable.ReadTx
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				kept = tx
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			view(t, f.db, func(r *bolttable.ReadTx) { keptRead = r })
			before := servedID(t, f.db)
			var writes []string
			restore := bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })
			t.Cleanup(restore)
			err := c.call(f, kept, keptRead)
			restore()
			if !errors.Is(err, bolttable.ErrTxDone) {
				t.Errorf("%s after the function returned = %v, want ErrTxDone", c.name, err)
			}
			if len(writes) != 0 || servedID(t, f.db) != before {
				t.Errorf("%s after the function returned wrote %q", c.name, writes)
			}
		})
	}
}

// TestTxAccessorsKeepTheirValues is TestTxUseAfterReturn's accessor
// half: the calls with no error result answer after the end what they
// answered during the transaction.
// TestTxEndWaitsForCallsInProgress leaks a Tx to a goroutine whose Put
// is still inside its counter function when fn returns: the call's answer
// waits for that Put, and a fault it ends in is the call's answer, with
// nothing committed. Each run of fn waits for its own Put to enter, since
// a Batch member's failed run is run again alone.
func TestTxEndWaitsForCallsInProgress(t *testing.T) {
	var gate struct {
		entered, release chan struct{}
		fail             error
	}
	s := mustSchema(t, "app")
	users := usersTable(t, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
	defineCounter(t, users, "count", func(_ uint64, v *user) (int64, error) {
		if v.Name == "leaked" {
			gate.entered <- struct{}{}
			<-gate.release
			return 1, gate.fail
		}
		return 1, nil
	})
	path := filepath.Join(t.TempDir(), "x.db")
	var db *bolttable.DB
	calls := []struct {
		run  func(fn func(*bolttable.Tx) error) error
		name string
	}{
		{name: "Create", run: func(fn func(*bolttable.Tx) error) error {
			d, err := bolttable.Create(t.Context(), path, s, storeOptions(), fn)
			if d != nil && err == nil {
				closeAtEnd(t, d)
				db = d
				return nil
			}
			return closeAnswer(t, d, err)
		}},
		{name: "Update", run: func(fn func(*bolttable.Tx) error) error { return db.Update(t.Context(), fn) }},
		{name: "Batch", run: func(fn func(*bolttable.Tx) error) error { return db.Batch(t.Context(), fn) }},
	}
	key := uint64(0)
	for _, c := range calls {
		for _, fail := range []error{errors.New("the leaked Put fails"), nil} {
			name := c.name + " faulting"
			if fail == nil {
				name = c.name + " finishing"
			}
			t.Run(name, func(t *testing.T) {
				if c.name != "Create" && db == nil {
					t.Fatal("no store to write: the Create arms failed")
				}
				key++
				k := key
				gate.entered, gate.release, gate.fail = make(chan struct{}, 2), make(chan struct{}), fail
				putErr := make(chan error, 2)
				answered := make(chan error, 1)
				go func() {
					answered <- c.run(func(tx *bolttable.Tx) error {
						go func() { putErr <- users.Put(tx, k, &user{Name: "leaked"}) }()
						<-gate.entered
						return nil
					})
				}()
				select {
				case err := <-answered:
					// The Put stays held: released, it would read the gate the
					// next case rewrites.
					abortStray(t, fmt.Sprintf("%s answered %v while a Put on its Tx was in progress", c.name, err))
				case <-time.After(100 * time.Millisecond):
				}
				close(gate.release)
				perr, err := <-putErr, <-answered
				if fail == nil {
					if perr != nil || err != nil {
						t.Errorf("leaked Put = %v, %s = %v; want both nil", perr, c.name, err)
					}
				} else if !errors.Is(perr, fail) || !errors.Is(err, fail) {
					t.Errorf("leaked Put = %v, %s = %v; want the Put's fault as both", perr, c.name, err)
				}
				if db == nil {
					return
				}
				view(t, db, func(r *bolttable.ReadTx) {
					if _, ok := bolttable.StoredRow(r, users, u64(k)); ok != (fail == nil) {
						t.Errorf("row %d stored = %v after %s, want %v", k, ok, name, fail == nil)
					}
				})
			})
		}
	}
}

// TestViewEndWaitsForReadsInProgress leaks a View's ReadTx to a
// goroutine whose read is inside its engine access when fn returns: View
// answers only after that read, which answers what the snapshot holds.
func TestViewEndWaitsForReadsInProgress(t *testing.T) {
	hit := bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1}
	for _, c := range []struct {
		read func(f *fixture, r *bolttable.ReadTx) error
		name string
	}{
		{name: "Get", read: func(f *fixture, r *bolttable.ReadTx) error {
			if v, found, err := f.users.Get(r, 1); err != nil || !found || v.Name != "a" {
				return fmt.Errorf("Get = %+v, %v, %w", v, found, err)
			}
			return nil
		}},
		{name: "Table.Scan", read: func(f *fixture, r *bolttable.ReadTx) error {
			n := 0
			err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
			if err != nil || n != 1 {
				return fmt.Errorf("Scan visited %d rows: %w", n, err)
			}
			return nil
		}},
		{name: "Index.Scan", read: func(f *fixture, r *bolttable.ReadTx) error {
			n := 0
			err := f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return true, nil })
			if err != nil || n != 1 {
				return fmt.Errorf("Index.Scan visited %d entries: %w", n, err)
			}
			return nil
		}},
		{name: "Lookup", read: func(f *fixture, r *bolttable.ReadTx) error {
			if got, found, err := f.byEmail.Lookup(r, hit.IndexKey); err != nil || !found || got.RowKey != 1 {
				return fmt.Errorf("Lookup = %+v, %v, %w", got, found, err)
			}
			return nil
		}},
		{name: "Index.Row", read: func(f *fixture, r *bolttable.ReadTx) error {
			if v, found, err := f.byEmail.Row(r, hit); err != nil || !found || v.Name != "a" {
				return fmt.Errorf("Index.Row = %+v, %v, %w", v, found, err)
			}
			return nil
		}},
		{name: "Sequence", read: func(f *fixture, r *bolttable.ReadTx) error {
			if n, err := f.users.Sequence(r); err != nil || n != 1 {
				return fmt.Errorf("Sequence = %d, %w", n, err)
			}
			return nil
		}},
		{name: "Counter.Total", read: func(f *fixture, r *bolttable.ReadTx) error {
			if n, err := f.count.Total(r); err != nil || n != 1 {
				return fmt.Errorf("Total = %d, %w", n, err)
			}
			return nil
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			mustPut(t, f, 1, user{Name: "a", Email: "a@x", Tags: []string{"t"}})
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(bolttable.SetEngineReadFault(func() { once.Do(func() { close(entered); <-release }) }))
			readErr, answered := make(chan error, 1), make(chan error, 1)
			go func() {
				answered <- f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
					go func() { readErr <- c.read(f, r) }()
					<-entered
					return nil
				})
			}()
			select {
			case err := <-answered:
				// The read stays held: released after its View ended, it
				// would read an engine transaction rolled back under it.
				abortStray(t, fmt.Sprintf("View answered %v while the leaked %s on its ReadTx was in progress", err, c.name))
			case <-time.After(100 * time.Millisecond):
			}
			close(release)
			if err := <-readErr; err != nil {
				t.Errorf("the leaked read: %v", err)
			}
			if err := <-answered; err != nil {
				t.Errorf("View = %v", err)
			}
		})
	}
}

// TestTxEndParksUntilTheLastExit holds a call in progress across a
// transaction's end: the end parks on a channel receive, never spinning,
// refuses every later call, and returns once the held call exits.
func TestTxEndParksUntilTheLastExit(t *testing.T) {
	enter, exit, end := bolttable.NewTxState()
	if !enter() {
		t.Fatal("enter on a live transaction = false")
	}
	ended := make(chan struct{})
	go func() { end(); close(ended) }()
	blockedIn(t, "chan receive", "bolttable/v2.(*txState).end(", "")
	if enter() {
		t.Error("enter after the end began = true")
	}
	select {
	case <-ended:
		t.Fatal("the end returned with a call in progress")
	default:
	}
	exit()
	await(t, ended, "the end's return after the last exit")
}

func TestTxAccessorsKeepTheirValues(t *testing.T) {
	f := newFixture(t)
	var kept *bolttable.Tx
	var read *bolttable.ReadTx
	var ctx, readCtx context.Context
	var fault error
	op := bolttable.Op{Now: stampBase, App: "app"}
	_ = update(t, f.db, func(tx *bolttable.Tx) error {
		kept = tx
		if err := tx.SetOp(op); err != nil {
			t.Fatal(err)
		}
		fault = f.users.Put(tx, 1, nil)
		read, ctx, readCtx = tx.Read(), tx.Context(), tx.Read().Context()
		return nil
	})
	if fault == nil {
		t.Fatal("the nil-value Put did not fault")
	}
	if kept.Read() != read || kept.Context() != ctx || kept.Read().Context() != readCtx {
		t.Error("Read or Context answered another value after the end")
	}
	if got, ok := kept.Op(); !ok || got != op {
		t.Errorf("Op after the end = %v, %v; want the bound Op", got, ok)
	}
	if kept.Err() != fault { //nolint:errorlint // the identical fault value
		t.Errorf("Err after the end = %v, want the fault %v", kept.Err(), fault)
	}
	if _, err := f.count.Total(kept.Read()); !errors.Is(err, bolttable.ErrTxDone) {
		t.Errorf("a read through the kept Read() = %v, want ErrTxDone", err)
	}
	wantReentrant(t, f.db.View(kept.Context(), viewNothing), "View")
	var keptView context.Context
	view(t, f.db, func(r *bolttable.ReadTx) { keptView = r.Context() })
	wantReentrant(t, f.db.Update(keptView, func(*bolttable.Tx) error { return nil }), "Update")
}

// TestLeakedReadTxNeverReadsReleasedMemory reads through a View's ReadTx
// from a goroutine that outlives the View while commits grow the mapping:
// each read answers the snapshot's value until the end, then ErrTxDone.
func TestLeakedReadTxNeverReadsReleasedMemory(t *testing.T) {
	for _, c := range []struct {
		read func(f *fixture, r *bolttable.ReadTx) (bool, error) // true when the snapshot's value
		name string
	}{
		{name: "Counter.Total", read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n, err := f.count.Total(r)
			return n == 50, err
		}},
		{name: "Get", read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			v, found, err := f.users.Get(r, 50)
			return found && v.Name == "seed", err
		}},
	} {
		t.Run(c.name, func(t *testing.T) { leakRead(t, c.read) })
	}
}

func leakRead(t *testing.T, read func(f *fixture, r *bolttable.ReadTx) (bool, error)) {
	f := newFixture(t)
	for k := range uint64(50) {
		mustPut(t, f, k+1, user{Name: "seed"})
	}
	held, release, viewed := make(chan *bolttable.ReadTx), make(chan struct{}), make(chan error, 1)
	go func() {
		defer close(held)
		viewed <- f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
			held <- r
			<-release
			return nil
		})
	}()
	r := await(t, held, "the View's callback")
	if r == nil {
		t.Fatalf("View = %v before its callback ran", await(t, viewed, "the View's answer"))
	}
	type result struct {
		err error
		ok  bool
	}
	var released atomic.Bool // stored before release closes, so before the View's end
	var reads, done int
	var bad error // the reader's, read once it finished
	first, stop, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	record := func(ok bool, err error) {
		switch late := released.Load(); {
		case err == nil && ok && done == 0:
			if reads++; reads == 20 {
				close(first)
			}
		case late && errors.Is(err, bolttable.ErrTxDone):
			done++
		case bad == nil:
			bad = fmt.Errorf("value %v, error %v after %d ErrTxDone answers (released: %v)", ok, err, done, late)
		}
	}
	ask := make(chan chan result, 1)
	go func() {
		defer close(finished)
		for {
			record(read(f, r))
			select {
			case reply := <-ask:
				ok, err := read(f, r)
				record(ok, err)
				reply <- result{err, ok}
			case <-stop:
				return
			default:
			}
		}
	}()
	var stopped, ended bool
	var grown chan error
	fail := func(format string, args ...any) {
		if !stopped {
			close(stop)
			await(t, finished, "the leaked reader's end")
		}
		if !released.Load() {
			released.Store(true)
			close(release)
		}
		if !ended {
			await(t, viewed, "the View's end")
		}
		if grown != nil {
			await(t, grown, "the growth writes' end")
		}
		t.Fatalf(format+" (the leaked reader saw %v)", append(args, bad)...)
	}
	query := func(what string) result {
		reply := make(chan result, 1)
		ask <- reply
		got, ok := receive(reply)
		if !ok {
			fail("%s never came", what)
		}
		return got
	}
	if _, ok := receive(first); !ok {
		fail("the leaked reader's first results never came")
	}
	grown = make(chan error, 1)
	go func() {
		for k := range uint64(200) {
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				return f.users.Put(tx, 1000+k, &user{Name: string(make([]byte, 4096))})
			}); err != nil {
				grown <- fmt.Errorf("Put %d: %w", 1000+k, err)
				return
			}
		}
		grown <- nil
	}()
	err, ok := receive(grown)
	switch {
	case !ok:
		fail("the growth writes never ended while the View was held")
	case err != nil:
		grown = nil
		fail("%v", err)
	}
	grown = nil
	if got := query("a read while the View is held after the growth"); got.err != nil || !got.ok {
		fail("a read while the View is held after the growth = %v, %v; want the snapshot's value", got.ok, got.err)
	}
	released.Store(true)
	close(release)
	err, ok = receive(viewed)
	if !ok {
		fail("the View's end never came while the reader ran")
	}
	ended = true
	if err != nil {
		fail("View = %v", err)
	}
	if got := query("a read after the View returned"); !errors.Is(got.err, bolttable.ErrTxDone) {
		fail("a read after the View returned = %v, %v; want ErrTxDone", got.ok, got.err)
	}
	stopped = true
	close(stop)
	await(t, finished, "the leaked reader's end")
	if bad != nil {
		t.Errorf("the leaked reader saw %v, want only the snapshot's value and then ErrTxDone", bad)
	}
}
