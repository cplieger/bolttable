package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

func init() {
	entryPointHandles["a pinned DB and the Live"] = liveEntryPoints
	waitingArms["Live's waiting calls"] = liveWaitingCalls
	leaseArms = append(leaseArms, func(t *testing.T, ctx context.Context, path string) {
		o := storeOptions()
		o.LockWait = time.Hour
		l, err := bolttable.NewLive(ctx, path, readSchema(t), o)
		if l != nil {
			_ = l.Close(closeContext(t))
		}
		if !errors.Is(err, bolttable.ErrLocked) || !strings.Contains(err.Error(), "once") {
			t.Errorf("NewLive of %s = %v, want ErrLocked naming the single try", path, err)
		}
	})
	leaseContexts["an OnOpen hook"] = func(t *testing.T, try func(*testing.T, context.Context)) {
		path, s, _ := liveStore(t)
		l := newLive(t, path, s, storeOptions())
		mustOnOpen(t, l, func(ctx context.Context, _ *bolttable.DB, _ bolttable.Report) error {
			try(t, ctx)
			return nil
		})
		if err := l.Open(t.Context()); err != nil {
			t.Error(err)
		}
	}
	for _, c := range []struct {
		name  string
		class bolttable.Class
	}{{"commit unknown", unwritable}, {"unclassed hook error", unreadable}, {"hook error over ErrCorrupt", bolttable.ClassDamaged}} {
		for _, call := range []string{"write", "read"} {
			closedCases = append(closedCases, closedCase{
				name: "a Live whose open failed: " + c.name + ", a " + call, store: "app", class: c.class,
				run: func(t *testing.T) error { return failedLiveCall(t, c.name, call) },
			})
		}
	}
	diagnosticsCases = append(diagnosticsCases, diagnosticsCase{"OnOpen hook error and panic", onOpenDiagnostics})
	writeOutcomeCases = append(writeOutcomeCases, writeOutcomeCase{
		name: "a write on a Live a failed hook closed", want: bolttable.OutcomeRefused,
		err: func(t *testing.T) error { return failedLiveCall(t, "unclassed hook error", "write") },
	})
}

// failedLive is a Live whose open failed by how, and the cause Open answered.
func failedLive(t *testing.T, how string) (*bolttable.Live, *bolttable.Table[uint64, row], error) {
	t.Helper()
	path := newStore(t)
	s, users := storeTables(t)
	o := storeOptions()
	if how == "commit unknown" {
		var f metaFault
		f.armed.Store(true)
		o = bolttabletest.WithFaults(o, f.faults())
		s = extendedSchema(t)
	}
	l := newLive(t, path, s, o)
	if how != "commit unknown" {
		cause := errors.New("hook " + hookSecret)
		if how == "hook error over ErrCorrupt" {
			cause = fmt.Errorf("%w: hook %s", bolttable.ErrCorrupt, hookSecret)
		}
		mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error { return cause })
	}
	err := l.Open(t.Context())
	if err == nil {
		t.Fatalf("the %s open succeeded", how)
	}
	return l, users, err
}

// failedLiveCall makes one call of kind call on a Live whose open failed by
// how, checking that Err answers the open's cause and the call no text of it.
func failedLiveCall(t *testing.T, how, call string) error {
	t.Helper()
	l, users, cause := failedLive(t, how)
	if l.Err() != cause {
		t.Errorf("Err() = %v, want the cause %v itself", l.Err(), cause)
	}
	var err error
	if call == "write" {
		err = returns(t, "the Update", func() error { return l.Update(t.Context(), putRow(users, 1, 1)) })
	} else {
		err = returns(t, "the View", func() error { return l.View(t.Context(), viewNothing) })
	}
	if _, ok := errors.AsType[*bolttable.CallbackError](err); ok || strings.Contains(err.Error(), hookSecret) {
		t.Errorf("%s = %v, want no *CallbackError and no text of the cause", call, err)
	}
	return err
}

func onOpenDiagnostics(t *testing.T) ([]error, []string) {
	var answers []error
	for _, panics := range []bool{false, true} {
		path, s, _ := liveStore(t)
		l := newLive(t, path, s, storeOptions())
		mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
			if panics {
				panic("row " + storedMarker)
			}
			return errors.New("row " + storedMarker)
		})
		answers = append(answers, l.Open(t.Context()), l.Err(), returns(t, "the View", func() error { return l.View(t.Context(), viewNothing) }))
		_, err := l.Report(t.Context())
		answers = append(answers, err)
	}
	for _, err := range answers {
		if err == nil {
			t.Error("a failed hook's handle answered nil")
		}
	}
	return answers, nil
}

// liveEntryPoints is TestEveryEntryPointChecksMarkers' arm over a pinned
// DB and the Live's forwarders, inside a Live's View while a writer's
// commit is held.
func liveEntryPoints(t *testing.T, cases []entryPointCase) {
	l, users := openLive(t, storeOptions())
	pinned, release, err := l.Pin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	held, unhold := make(chan struct{}), make(chan struct{})
	restore := bolttable.SetCommitHook(func(commit func() error) error {
		close(held)
		<-unhold
		return commit()
	})
	t.Cleanup(restore)
	committed := make(chan error, 1)
	go func() { committed <- l.Update(t.Context(), putRow(users, 1, 1)) }()
	<-held
	restore()
	forwarders := []entryPointCase{
		{name: "View", call: func(ctx context.Context, _ *bolttable.DB) error { return l.View(ctx, viewNothing) }},
		{name: "Update", call: func(ctx context.Context, _ *bolttable.DB) error { return l.Update(ctx, putRow(users, 2, 2)) }},
		{name: "Batch", call: func(ctx context.Context, _ *bolttable.DB) error { return l.Batch(ctx, putRow(users, 3, 3)) }},
		{name: "Report", call: func(ctx context.Context, _ *bolttable.DB) error { _, err := l.Report(ctx); return err }},
	}
	returnsWithin(t, "the calls inside a Live's View", func() {
		if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
			for _, c := range cases {
				t.Run("pinned "+c.name, func(t *testing.T) { wantReentrant(t, c.call(r.Context(), pinned), c.name) })
			}
			for _, c := range forwarders {
				wantReentrant(t, c.call(r.Context(), nil), c.name)
			}
			_, inner, err := l.Pin(r.Context())
			if err != nil {
				t.Errorf("Pin inside the View = %v, want a pin", err)
			} else {
				inner()
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
	close(unhold)
	if err := <-committed; err != nil {
		t.Errorf("the held commit = %v, want it to complete", err)
	}
}

// liveWaitingCalls is TestWaitingCallsFromInsideAreReentrant's Live arm:
// Close, Open and Reopen with a write's, a read's, a delivery's and a
// hook's context of the same handle answer ErrReentrant.
func liveWaitingCalls(t *testing.T) {
	var l *bolttable.Live
	var got events
	refuse := func(where string, ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, waitLimit())
		defer cancel()
		for name, call := range map[string]func(context.Context) error{"Close": l.Close, "Open": l.Open, "Reopen": l.Reopen} {
			if err := call(ctx); !errors.Is(err, bolttable.ErrReentrant) || !strings.Contains(err.Error(), name) {
				got.add("%s from %s = %v", name, where, err)
			}
		}
	}
	path, s, users := liveStore(t)
	o := storeOptions()
	o.OnCommit = func(ctx context.Context, _ bolttable.Change) { refuse("OnCommit", ctx) }
	l = newLive(t, path, s, o)
	mustOnOpen(t, l, func(ctx context.Context, _ *bolttable.DB, _ bolttable.Report) error {
		refuse("a hook", ctx)
		return nil
	})
	returnsWithin(t, "the waiting calls from inside", func() {
		if err := l.Open(t.Context()); err != nil {
			t.Error(err)
		}
		_ = returns(t, "the Update", func() error {
			return l.Update(t.Context(), func(tx *bolttable.Tx) error {
				refuse("a write transaction", tx.Context())
				return users.Put(tx, 1, &row{N: 1})
			})
		})
		_ = returns(t, "the View", func() error {
			return l.View(t.Context(), func(r *bolttable.ReadTx) error {
				refuse("a read transaction", r.Context())
				return nil
			})
		})
	})
	if g := got.all(); len(g) != 0 {
		t.Errorf("%q, want ErrReentrant naming each call", g)
	}
	if err := returns(t, "the View", func() error { return l.View(t.Context(), viewNothing) }); err != nil {
		t.Errorf("View after the refused calls = %v, want the handle open", err)
	}
}
