package bolttable_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// Under GODEBUG=panicnil=1, recover answers nil for panic(nil), as it does
// for no panic: these callers' panic(nil) must still read as a failure.

func TestBatchMemberPanickingNilStoresNothing(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	db, _ := loggedStore(t)
	errPanicked := errors.New("the panic reached the caller")
	answer := make(chan error, 1)
	go func() {
		returned := false
		defer func() {
			if !returned {
				_ = recover()
				answer <- errPanicked
			}
		}()
		err := db.Batch(t.Context(), func(tx *bolttable.Tx) error {
			if err := put(tx, "p"); err != nil {
				return err
			}
			panic(nil)
		})
		returned = true
		answer <- err
	}()
	select {
	case err := <-answer:
		if err == nil {
			t.Error("Batch = nil, want the member's panic or a failure")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the member never answered")
	}
	if stored(t, db, "p") {
		t.Error("the member that panicked stored its write")
	}
}

func TestAfterCommitPanickingNilIsReported(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	var got panics
	o := storeOptions()
	o.OnCallbackPanic = got.report
	db, users := callbackStore(t, o)
	err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := users.Put(tx, 1, &row{N: 1}); err != nil {
			return err
		}
		return tx.AfterCommit(func(context.Context) { panic(nil) })
	})
	if err != nil {
		t.Fatalf("Update = %v, want nil", err)
	}
	if ps := got.all(); len(ps) != 1 || ps[0].Panic == nil || ps[0].Panic.Value != nil {
		t.Errorf("reports = %+v, want one report whose panic value is nil", ps)
	}
}

func TestOnOpenHookPanickingNilClosesHandle(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	path, s, _ := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error { panic(nil) })
	err := l.Open(t.Context())
	ce, ok := errors.AsType[*bolttable.CallbackError](err)
	if !ok || ce.Kind != bolttable.CallbackOpen {
		t.Fatalf("Open = %v, want a *CallbackError of kind open", err)
	}
	if pe, ok := errors.AsType[*bolttable.PanicError](err); !ok || pe.Value != nil {
		t.Errorf("Open = %v, want a *PanicError whose value is nil", err)
	}
	if call := l.View(t.Context(), viewNothing); !errors.Is(call, bolttable.ErrClosed) {
		t.Errorf("View after the failed hook = %v, want ErrClosed", call)
	}
}
