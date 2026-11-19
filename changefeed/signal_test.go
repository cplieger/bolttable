package changefeed

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// holdWriter starts an Update on live that writes nothing and holds the
// writer until the returned release, which waits for it to return.
func holdWriter(t *testing.T, live *bolttable.Live) (release func()) {
	t.Helper()
	entered, unblock, returned := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		returned <- live.Update(context.Background(), func(*bolttable.Tx) error {
			close(entered)
			<-unblock
			return nil
		})
	}()
	select {
	case <-entered:
	case err := <-returned:
		t.Fatalf("holding the writer: %v", err)
	}
	return func() {
		close(unblock)
		if err := <-returned; err != nil {
			t.Errorf("held Update: %v", err)
		}
	}
}

func (fx *fixture) floor(t testing.TB, view int, source, kind string) uint64 {
	t.Helper()
	return fx.feed.stateOf(t, view, source).floors[kind]
}

func TestSignalBurstIsOneFlag(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	head := storeHead(t, fx.store)
	release := holdWriter(t, fx.store)
	done := make(chan struct{})
	go func() {
		for range 2000 {
			fx.feed.Signal("store", "alerts")
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		release()
		t.Fatal("2,000 Signal calls did not return while the writer was held")
	}
	release()
	eventually(t, "a commit of alerts after the writer is released, with no flag left", func() bool {
		return fx.floor(t, viewAdmin, "store", "alerts") > 0 && fx.feed.byName["store"].pending.Load() == 0
	})
	holdWriter(t, fx.store)()
	// One commit may have taken the first flag before the writer was held;
	// every later call of the burst sets the same one flag.
	if got := storeHead(t, fx.store) - head; got < 1 || got > 2 {
		t.Errorf("mark-only commits for 2,000 Signal calls = %d, want 1 or 2", got)
	}
}

func TestSignalCommitsMarkOnly(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	head := storeHead(t, fx.store)
	fx.feed.Signal("store", "alerts")
	eventually(t, "the alerts floor at 1", func() bool { return fx.floor(t, viewAdmin, "store", "alerts") == 1 })

	if err := fx.store.View(t.Context(), func(r *bolttable.ReadTx) error {
		p, err := r.Since(head, 10)
		if err != nil {
			return err
		}
		if len(p.Changes) != 1 || len(p.Changes[0].Subjects) != 0 || !slices.Equal(p.Changes[0].Marks, []string{"alert"}) {
			t.Errorf("log after one Signal = %+v, want one change with mark alert and no subject", p.Changes)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	a := fx.catchUp(t, viewAdmin, "store", 0)
	if !slices.Equal(a.signals, []string{"alerts"}) || len(a.upserts) != 0 || len(a.removed) != 0 {
		t.Errorf("catch-up after a Signal: signals %v upserts %v removed %v, want [alerts] and nothing else", a.signals, a.upserts, a.removed)
	}
	if got := fx.feed.stateOf(t, viewRead, "store"); got.rev != 0 {
		t.Errorf("read view, which holds no alerts: rev %d, want 0", got.rev)
	}
}

func TestSignalStaysPendingAcrossSwap(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	before := fx.feed.stateOf(t, viewAdmin, "store").epoch
	if err := fx.store.Swap(t.Context(), func() error {
		fx.feed.Signal("store", "alerts")
		eventually(t, "the signal's commit refused while the handle swaps", func() bool {
			return fx.logs.count("level=DEBUG", "signal commit deferred", "source=store", "kind=alerts") > 0
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the alerts floor at 1 after the reopen", func() bool { return fx.floor(t, viewAdmin, "store", "alerts") == 1 })
	st := fx.feed.stateOf(t, viewAdmin, "store")
	if st.epoch == before || st.rev != 1 {
		t.Errorf("after the swap: epoch %s rev %d, want a new epoch than %s and rev 1", st.epoch, st.rev, before)
	}
	if a := fx.catchUp(t, viewAdmin, "store", 0); !slices.Equal(a.signals, []string{"alerts"}) {
		t.Errorf("catch-up of the new epoch: signals %v, want [alerts]", a.signals)
	}
}

func TestSignalRefusals(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	head := storeHead(t, fx.store)
	for _, c := range []struct{ name, source, kind string }{
		{"undeclared kind", "store", "nope"},
		{"Rows kind", "store", "runs"},
		{"kind with no mark", "store", "budgets"},
		{"kind of another source", "store", "settings"},
		{"unlogged source", "live", "queue"},
		{"undeclared source", "other", "alerts"},
	} {
		t.Run(c.name, func(t *testing.T) {
			fx.feed.Signal(c.source, c.kind)
			if n := fx.logs.count("level=ERROR", "source="+c.source, "kind="+c.kind); n != 1 {
				t.Errorf("ERROR lines naming %s and %s = %d, want 1; log:\n%s", c.source, c.kind, n, fx.logs)
			}
			for _, name := range []string{"store", "settings"} {
				if p := fx.feed.byName[name].pending.Load(); p != 0 {
					t.Errorf("source %s pending %b after a refused Signal, want none", name, p)
				}
			}
		})
	}
	fx.feed.Signal("store", "alerts")
	eventually(t, "the alerts floor at 1", func() bool { return fx.floor(t, viewAdmin, "store", "alerts") == 1 })
	if got := storeHead(t, fx.store) - head; got != 1 {
		t.Errorf("store commits after the refusals and one Signal = %d, want 1", got)
	}
}

func TestShutdownStopsSignals(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	fx.feed.Signal("store", "alerts")
	eventually(t, "the alerts floor at 1 before Shutdown", func() bool { return fx.floor(t, viewAdmin, "store", "alerts") == 1 })
	head := storeHead(t, fx.store)
	release := holdWriter(t, fx.store)
	fx.feed.Signal("store", "alerts")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := fx.feed.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown with a Signal waiting on the writer = %v, want nil", err)
	}
	release()
	fx.feed.Signal("store", "alerts")
	holdWriter(t, fx.store)()
	if got := storeHead(t, fx.store); got != head {
		t.Errorf("store head after Shutdown = %d, want %d: no flag committed", got, head)
	}
}
