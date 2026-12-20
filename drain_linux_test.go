package bolttable_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// wantDrainError answers err's *DrainError of op, failing the test unless
// err is one matching context.DeadlineExceeded.
func wantDrainError(t *testing.T, err error, op string) *bolttable.DrainError {
	t.Helper()
	de, ok := errors.AsType[*bolttable.DrainError](err)
	if !ok || de.Op != op || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v, want a *DrainError of %s matching context.DeadlineExceeded", err, op)
	}
	return de
}

// holderOf answers de's holder of kind, failing the test when it names none.
func holderOf(t *testing.T, de *bolttable.DrainError, kind bolttable.HolderKind) bolttable.Holder {
	t.Helper()
	for _, h := range de.Holders {
		if h.Kind == kind {
			return h
		}
	}
	t.Errorf("holders %+v name no %s", de.Holders, kind)
	return bolttable.Holder{}
}

func TestDrainNamesHolders(t *testing.T) {
	var blockCommit atomic.Bool
	inCommit, leaveCommit := make(chan struct{}), make(chan struct{})
	var once sync.Once
	o := storeOptions()
	o.OnCommit = func(context.Context, bolttable.Change) {
		if blockCommit.Load() {
			once.Do(func() { close(inCommit); <-leaveCommit })
		}
	}
	l, users := openLive(t, o)
	if err := l.Update(t.Context(), putRow(users, 1, 1)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	inScan, leaveScan := make(chan struct{}), make(chan struct{})
	scanned := make(chan error, 1)
	go func() {
		scanned <- l.View(bolttable.WithLabel(t.Context(), "scan"), func(r *bolttable.ReadTx) error {
			return users.Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) {
				close(inScan)
				<-leaveScan
				return false, nil
			})
		})
	}()
	<-inScan
	_, release, err := l.Pin(bolttable.WithLabel(t.Context(), "export"))
	if err != nil {
		t.Fatal(err)
	}
	blockCommit.Store(true)
	written := make(chan error, 1)
	go func() { written <- l.Update(bolttable.WithLabel(t.Context(), "write"), putRow(users, 2, 2)) }()
	<-inCommit
	epoch := l.Epoch()
	de := wantDrainError(t, expired(t, l.Reopen), "reopen")
	for kind, label := range map[bolttable.HolderKind]string{bolttable.HolderView: "scan", bolttable.HolderPin: "export", bolttable.HolderUpdate: "write"} {
		if h := holderOf(t, de, kind); h.Label != label || h.Started.Before(start) || h.Started.After(time.Now()) {
			t.Errorf("the %s holder = %+v, want label %q and a start since the test began", kind, h, label)
		}
	}
	holderOf(t, de, bolttable.HolderDelivery)
	if !slices.IsSortedFunc(de.Holders, func(a, b bolttable.Holder) int { return a.Started.Compare(b.Started) }) {
		t.Errorf("holders %+v, want oldest first", de.Holders)
	}
	if l.Epoch() != epoch {
		t.Error("the expired Reopen changed the open")
	}
	if err := l.View(t.Context(), viewNothing); err != nil {
		t.Errorf("a View after the expired Reopen = %v, want admission reopened", err)
	}
	release()
	close(leaveScan)
	close(leaveCommit)
	if err := <-scanned; err != nil {
		t.Error(err)
	}
	if err := <-written; err != nil {
		t.Error(err)
	}
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Errorf("a second Reopen = %v, want it to proceed", err)
	}
	t.Run("a Reopen held in a hook", drainNamesMaintenance)
	t.Run("an unlabelled holder names its caller", func(t *testing.T) {
		l, _ := openLive(t, storeOptions())
		_, release, err := l.Pin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		de := wantDrainError(t, expired(t, l.Reopen), "reopen")
		if h := holderOf(t, de, bolttable.HolderPin); !strings.Contains(h.Label, "TestDrainNamesHolders") {
			t.Errorf("the unlabelled pin's label = %q, want its caller's function name", h.Label)
		}
	})
	t.Run("a pin taken and released in one function", func(t *testing.T) {
		l, _ := openLive(t, storeOptions())
		size := func() {
			db, release, err := l.Pin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			if err := db.View(t.Context(), viewNothing); err != nil {
				t.Error(err)
			}
		}
		size()
		if err := l.Reopen(watchContext(t)); err != nil {
			t.Errorf("Reopen after the pattern = %v, want no holder left", err)
		}
	})
}

// drainNamesMaintenance is TestDrainNamesHolders' arm over a Reopen whose
// hook blocks: a Close behind it names a maintenance holder.
func drainNamesMaintenance(t *testing.T) {
	path, s, _ := liveStore(t)
	l := newLive(t, path, s, storeOptions())
	var block atomic.Bool
	inHook, leaveHook := make(chan struct{}), make(chan struct{})
	mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
		if block.Load() {
			close(inHook)
			<-leaveHook
		}
		return nil
	})
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	block.Store(true)
	leave := sync.OnceFunc(func() { close(leaveHook) })
	t.Cleanup(leave)
	reopened := make(chan error, 1)
	go func() { reopened <- l.Reopen(closeContext(t)) }()
	await(t, inHook, "the reopen's open hook")
	de := wantDrainError(t, expired(t, l.Close), "close")
	holderOf(t, de, bolttable.HolderMaintenance)
	leave()
	if err := await(t, reopened, "the Reopen's answer"); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(closeContext(t)); err != nil {
		t.Errorf("Close after the hook returned = %v", err)
	}
}
