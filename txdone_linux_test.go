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

// mutations is every call that writes through a Tx.
var mutations = []struct {
	call func(f *fixture, tx *bolttable.Tx) error
	name string
}{
	{name: "Put", call: func(f *fixture, tx *bolttable.Tx) error { return f.users.Put(tx, 7, &user{Name: "late"}) }},
	{name: "Insert", call: func(f *fixture, tx *bolttable.Tx) error { return f.users.Insert(tx, 7, &user{Name: "late"}) }},
	{name: "UpdateExisting", call: func(f *fixture, tx *bolttable.Tx) error { return f.users.UpdateExisting(tx, 1, &user{Name: "late"}) }},
	{name: "Delete", call: func(f *fixture, tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err }},
	{name: "NextID", call: func(f *fixture, tx *bolttable.Tx) error { _, err := f.users.NextID(tx); return err }},
	{name: "KeepNewest", call: func(f *fixture, tx *bolttable.Tx) error { _, err := f.users.KeepNewest(tx, 1); return err }},
	{name: "DeleteBefore", call: func(f *fixture, tx *bolttable.Tx) error {
		_, err := f.byTag.DeleteBefore(tx, []byte("z"), 1)
		return err
	}},
	{name: "Filled", call: func(_ *fixture, tx *bolttable.Tx) error { return tx.Filled(nil) }},
	{name: "AfterCommit", call: func(_ *fixture, tx *bolttable.Tx) error { return tx.AfterCommit(func(context.Context) {}) }},
}

// reads is every call that reads through a ReadTx; each finds one record of
// a fixture that holds row 1 alone.
var reads = []read{readGet(1), readScan(), readLookup("a@x"), readIndex(byTag), readRow(byEmail, "a@x", 1), readTotal()}

// TestTxUseAfterReturn makes every call on a transaction kept past its
// function, and on none at all.
func TestTxUseAfterReturn(t *testing.T) {
	f := newFixture(t)
	mustPut(t, f, 1, user{Name: "a", Email: "a@x", Tags: []string{"t"}})
	var kept *bolttable.Tx
	var keptRead *bolttable.ReadTx
	noErr(t, update(t, f.db, func(tx *bolttable.Tx) error { kept = tx; return nil }))
	view(t, f.db, func(r *bolttable.ReadTx) { keptRead = r })
	before := servedID(t, f.db)
	writes := bucketWrites(t)
	for _, m := range mutations {
		for what, tx := range map[string]*bolttable.Tx{"an ended Tx": kept, "a nil Tx": nil} {
			if err := m.call(f, tx); !errors.Is(err, bolttable.ErrTxDone) {
				t.Errorf("%s on %s = %v, want ErrTxDone", m.name, what, err)
			}
		}
	}
	for _, rd := range reads {
		for what, r := range map[string]*bolttable.ReadTx{"an ended ReadTx": keptRead, "an ended Tx's Read": kept.Read(), "a nil ReadTx": nil} {
			if n, err := rd.call(r, f); !errors.Is(err, bolttable.ErrTxDone) || n != 0 {
				t.Errorf("%s on %s = %d, %v, want ErrTxDone", rd.name, what, n, err)
			}
		}
	}
	if len(*writes) != 0 || servedID(t, f.db) != before {
		t.Errorf("the calls wrote %q", *writes)
	}
}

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
	db := openSchema(t, filepath.Join(t.TempDir(), "x.db"), s)
	calls := []struct {
		run  func(fn func(*bolttable.Tx) error) error
		name string
	}{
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
					close(gate.release)
					t.Fatalf("%s answered %v while a Put on its Tx was in progress", c.name, err)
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
	for _, c := range reads {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			mustPut(t, f, 1, user{Name: "a", Email: "a@x", Tags: []string{"t"}})
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(bolttable.SetEngineReadFault(func() { once.Do(func() { close(entered); <-release }) }))
			readErr, answered := make(chan error, 1), make(chan error, 1)
			go func() {
				answered <- f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
					go func() {
						n, err := c.call(r, f)
						if n != 1 {
							err = fmt.Errorf("%s found %d, want 1: %w", c.name, n, err)
						}
						readErr <- err
					}()
					<-entered
					return nil
				})
			}()
			select {
			case err := <-answered:
				// The read stays held: released after its View ended, it
				// would read an engine transaction rolled back under it.
				t.Fatalf("View answered %v while the leaked %s on its ReadTx was in progress", err, c.name)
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

func TestTxAccessorsKeepTheirValues(t *testing.T) {
	f := newFixture(t)
	var kept *bolttable.Tx
	var read *bolttable.ReadTx
	var ctx, readCtx context.Context
	var fault error
	_ = update(t, f.db, func(tx *bolttable.Tx) error {
		kept = tx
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
	if kept.Err() != fault { //nolint:errorlint // the identical fault value
		t.Errorf("Err after the end = %v, want the fault %v", kept.Err(), fault)
	}
	returnsWithin(t, "a View given the kept Context", func() {
		wantReentrant(t, f.db.View(kept.Context(), viewNothing), "View")
	})
	var keptView context.Context
	view(t, f.db, func(r *bolttable.ReadTx) { keptView = r.Context() })
	returnsWithin(t, "an Update given a kept View's Context", func() {
		wantReentrant(t, f.db.Update(keptView, func(*bolttable.Tx) error { return nil }), "Update")
	})
}

// TestLeakedReadTxNeverReadsReleasedMemory reads through a View's ReadTx
// from a goroutine that outlives the View while commits grow the mapping:
// each read answers the snapshot's value until the end, then ErrTxDone.
func TestLeakedReadTxNeverReadsReleasedMemory(t *testing.T) {
	f := newFixture(t)
	for k := range uint64(50) {
		mustPut(t, f, k+1, user{Name: "seed"})
	}
	var leaked atomic.Pointer[bolttable.ReadTx]
	var reads, done atomic.Int64
	var other error
	var mu sync.Mutex
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for {
			r := leaked.Load()
			if r == nil {
				continue
			}
			v, found, err := f.users.Get(r, 50)
			switch {
			case err == nil && found && v.Name == "seed":
				reads.Add(1)
			case errors.Is(err, bolttable.ErrTxDone):
				if done.Add(1) >= 200 {
					return
				}
			default:
				mu.Lock()
				other = errors.Join(other, fmt.Errorf("%+v, %v, %w", v, found, err))
				mu.Unlock()
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	view(t, f.db, func(r *bolttable.ReadTx) {
		leaked.Store(r)
		eventually(t, "the leaked reader's first results", func() bool { return reads.Load() >= 20 })
		for k := range uint64(200) {
			mustPut(t, f, 1000+k, user{Name: string(make([]byte, 4096))})
		}
	})
	select {
	case <-finished:
	case <-time.After(watchdog):
		close(stop)
		t.Fatal("the leaked reader never saw ErrTxDone")
	}
	if other != nil {
		t.Errorf("the leaked reader saw %v, want only the snapshot's value and then ErrTxDone", other)
	}
	if reads.Load() == 0 {
		t.Error("the leaked reader saw no result during the View")
	}
}
