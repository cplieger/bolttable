package bolttable_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
)

func TestDrainWaitsForPin(t *testing.T) {
	l, _ := openLive(t, storeOptions())
	_, release, err := l.Pin(bolttable.WithLabel(t.Context(), "export"))
	if err != nil {
		t.Fatal(err)
	}
	epoch := l.Epoch()
	de := wantDrainError(t, expired(t, l.Reopen), "reopen")
	if len(de.Holders) != 1 || de.Holders[0].Kind != bolttable.HolderPin || de.Holders[0].Label != "export" {
		t.Errorf("holders %+v, want the one pin labelled export", de.Holders)
	}
	if l.Epoch() != epoch {
		t.Error("the expired Reopen changed the open")
	}
	reopened := make(chan error, 1)
	go func() { reopened <- l.Reopen(closeContext(t)) }()
	select {
	case err := <-reopened:
		t.Fatalf("Reopen returned %v with the pin held", err)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	if err := <-reopened; err != nil {
		t.Fatal(err)
	}
	if l.Epoch() == epoch {
		t.Error("the Reopen kept the old open")
	}
}

func TestPinRelease(t *testing.T) {
	l, users := openLive(t, storeOptions())
	db, release, err := l.Pin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(closeContext(t)); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("Close on a pinned DB = %v, want ErrMisuse", err)
	}
	if err := db.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Errorf("Update through the pin = %v", err)
	}
	inView, leaveView := make(chan struct{}), make(chan struct{})
	viewed := make(chan error, 1)
	go func() {
		viewed <- db.View(t.Context(), func(*bolttable.ReadTx) error { close(inView); <-leaveView; return nil })
	}()
	<-inView
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(release)
	}
	wg.Wait()
	if err := db.View(t.Context(), viewNothing); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("a View through the released pin = %v, want ErrClosed", err)
	}
	de := wantDrainError(t, expired(t, l.Reopen), "reopen")
	holderOf(t, de, bolttable.HolderPin)
	reopened := make(chan error, 1)
	go func() { reopened <- l.Reopen(closeContext(t)) }()
	select {
	case err := <-reopened:
		t.Fatalf("Reopen returned %v while the pin's View runs", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(leaveView)
	if err := <-viewed; err != nil {
		t.Error(err)
	}
	if err := <-reopened; err != nil {
		t.Fatalf("Reopen after the pin's last call = %v", err)
	}
	release()
	for name, err := range map[string]error{
		"Update": db.Update(t.Context(), putRow(users, 2, 2)),
		"Batch":  db.Batch(t.Context(), putRow(users, 3, 3)),
		"View":   db.View(t.Context(), viewNothing),
	} {
		if !errors.Is(err, bolttable.ErrClosed) {
			t.Errorf("%s after release = %v, want ErrClosed", name, err)
		}
	}
	if _, err := db.Report(t.Context()); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("Report after release = %v, want ErrClosed", err)
	}
	if err := db.Err(); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("Err after release = %v, want ErrClosed", err)
	}
	if db.WriteHealth() == nil {
		t.Error("WriteHealth after release is nil, want the open's value")
	}
	// The bubble's clock moves only while every goroutine in it is durably
	// blocked, so a Pin that waited for the drain would move it.
	t.Run("during a reopen's drain", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			l, _ := openLive(t, storeOptions())
			_, held, err := l.Pin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			hold := sync.OnceFunc(held)
			defer hold()
			reopened := make(chan error, 1)
			rctx, cancel := context.WithTimeout(t.Context(), time.Hour)
			defer cancel()
			go func() { reopened <- l.Reopen(rctx) }()
			synctest.Wait()
			start := time.Now()
			if _, rel, err := l.Pin(t.Context()); !errors.Is(err, bolttable.ErrClosed) || time.Since(start) != 0 {
				t.Errorf("Pin during the drain = %v after %v, want ErrClosed at once", err, time.Since(start))
				if err == nil {
					rel()
				}
			}
			hold()
			if err := await(t, reopened, "the Reopen"); err != nil {
				t.Fatal(err)
			}
		})
	})
}

func TestDroppedPinIsReleasedAndLogged(t *testing.T) {
	leakedLines := func(rec *recorder) (leaked []map[string]string) {
		for _, r := range rec.all() {
			if r.Message == "bolttable.pin.leaked" {
				a := attrs(r)
				leaked = append(leaked, map[string]string{"label": a["label"].String(), "age": a["age"].String()})
			}
		}
		return leaked
	}
	t.Run("dropped with its release", func(t *testing.T) {
		rec, logger := newRecorder()
		o := storeOptions()
		o.Logger = logger
		l, _ := openLive(t, o)
		func() {
			db, _, err := l.Pin(bolttable.WithLabel(t.Context(), "leaky"))
			if err != nil {
				t.Fatal(err)
			}
			if err := db.View(t.Context(), viewNothing); err != nil {
				t.Fatal(err)
			}
		}()
		var leaked []map[string]string
		eventually(t, "a pin.leaked line", func() bool {
			runtime.GC()
			leaked = leakedLines(rec)
			return len(leaked) != 0
		})
		if len(leaked) != 1 || leaked[0]["label"] != "leaky" || leaked[0]["age"] == "" {
			t.Fatalf("pin.leaked lines %v, want one naming the label leaky with its age", leaked)
		}
		if err := l.Reopen(watchContext(t)); err != nil {
			t.Errorf("Reopen after the dropped pin = %v, want it to drain", err)
		}
	})
	t.Run("its release kept", func(t *testing.T) {
		rec, logger := newRecorder()
		o := storeOptions()
		o.Logger = logger
		l, _ := openLive(t, o)
		var release func()
		func() {
			db, rel, err := l.Pin(bolttable.WithLabel(t.Context(), "held"))
			if err != nil {
				t.Fatal(err)
			}
			if err := db.View(t.Context(), viewNothing); err != nil {
				t.Fatal(err)
			}
			release = rel
		}()
		for range 200 {
			runtime.GC()
			time.Sleep(time.Millisecond)
		}
		if leaked := leakedLines(rec); len(leaked) != 0 {
			t.Errorf("pin.leaked lines %v with the release held, want none", leaked)
		}
		de := wantDrainError(t, expired(t, l.Reopen), "reopen")
		if h := holderOf(t, de, bolttable.HolderPin); h.Label != "held" {
			t.Errorf("the drain names pin %q, want held", h.Label)
		}
		release()
		if err := l.Reopen(watchContext(t)); err != nil {
			t.Errorf("Reopen after the release = %v, want it to drain", err)
		}
	})
}
