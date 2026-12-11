package bolttable_test

import (
	"context"
	"errors"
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
	returnsWithin(t, "a View given the kept Context", func() {
		wantReentrant(t, f.db.View(kept.Context(), viewNothing), "View")
	})
	var keptView context.Context
	view(t, f.db, func(r *bolttable.ReadTx) { keptView = r.Context() })
	returnsWithin(t, "an Update given a kept View's Context", func() {
		wantReentrant(t, f.db.Update(keptView, func(*bolttable.Tx) error { return nil }), "Update")
	})
}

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
			n, err := f.count.Total(r)
			switch {
			case err == nil && n == 50:
				reads.Add(1)
			case errors.Is(err, bolttable.ErrTxDone):
				if done.Add(1) >= 200 {
					return
				}
			default:
				mu.Lock()
				other = errors.Join(other, err)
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
		waitFor(t, "the leaked reader's first results", func() bool { return reads.Load() >= 20 })
		for k := range uint64(200) {
			mustPut(t, f, 1000+k, user{Name: string(make([]byte, 4096))})
		}
	})
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		close(stop)
		t.Fatal("the leaked reader never saw ErrTxDone")
	}
	if other != nil {
		t.Errorf("the leaked reader saw %v, want only the snapshot's total and then ErrTxDone", other)
	}
	if reads.Load() == 0 {
		t.Error("the leaked reader saw no result during the View")
	}
}

// waitFor polls cond every millisecond, failing the test after 5 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("%s did not happen within 5 s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
