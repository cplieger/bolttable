package bolttable_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// events is a concurrency-safe list of what the callbacks of a test saw.
type events struct {
	mu   sync.Mutex
	list []string
}

func (e *events) add(format string, args ...any) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.list = append(e.list, fmt.Sprintf(format, args...))
}

func (e *events) all() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.list)
}

// panics records every CallbackPanic an OnCallbackPanic received.
type panics struct {
	mu   sync.Mutex
	list []bolttable.CallbackPanic
}

func (p *panics) report(_ context.Context, cp bolttable.CallbackPanic) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.list = append(p.list, cp)
}

func (p *panics) all() []bolttable.CallbackPanic {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.list)
}

// changes records what each OnCommit call received.
type changes struct {
	mu   sync.Mutex
	list [][]bolttable.Change
}

func (c *changes) onCommit(_ context.Context, ch []bolttable.Change) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.list = append(c.list, ch)
}

func (c *changes) all() [][]bolttable.Change {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.list)
}

// keys answers the uint64 key of every change received, in order.
func (c *changes) keys() []uint64 {
	var out []uint64
	for _, chs := range c.all() {
		for _, ch := range chs {
			out = append(out, keyOf(ch))
		}
	}
	return out
}

// keyOf is a change's key in a table keyed by Uint64Key.
func keyOf(c bolttable.Change) uint64 { return binary.BigEndian.Uint64(c.Key) }

func putRow(tb *bolttable.Table[uint64, row], k uint64, n int) func(*bolttable.Tx) error {
	return func(tx *bolttable.Tx) error { return tb.Put(tx, k, &row{N: n}) }
}

// callbackStore creates a store of the tests' store schema under o and
// answers its users table.
func callbackStore(t *testing.T, o bolttable.Options) (*bolttable.DB, *bolttable.Table[uint64, row]) {
	t.Helper()
	db, users, _ := callbackStoreAt(t, o)
	return db, users
}

// callbackStoreAt is callbackStore with the store's path.
func callbackStoreAt(t *testing.T, o bolttable.Options) (*bolttable.DB, *bolttable.Table[uint64, row], string) {
	t.Helper()
	s, users := storeTables(t)
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := createStore(t.Context(), path, s, o, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db, users, path
}

// afterCommit is a write that puts k and registers fn as its AfterCommit.
func afterCommit(users *bolttable.Table[uint64, row], k uint64, fn func(context.Context)) func(*bolttable.Tx) error {
	return func(tx *bolttable.Tx) error {
		if err := users.Put(tx, k, &row{N: int(k)}); err != nil {
			return err
		}
		return tx.AfterCommit(fn)
	}
}

func TestCallbackPanicIsIsolated(t *testing.T) {
	labelled := func(t *testing.T, labels ...string) []context.Context {
		out := make([]context.Context, 0, len(labels))
		for _, l := range labels {
			out = append(out, bolttable.WithLabel(t.Context(), l))
		}
		return out
	}
	t.Run("an AfterCommit of a group's first call", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		var got panics
		o := storeOptions()
		o.OnCallbackPanic = got.report
		db, users := callbackStore(t, o)
		var ran atomic.Bool
		chs := joinInOrder(t, db, labelled(t, "first", "second"),
			afterCommit(users, 1, func(context.Context) { panic("boom") }),
			afterCommit(users, 2, func(context.Context) { ran.Store(true) }),
		)
		for i, ch := range chs {
			if err := await(t, ch, "a member"); err != nil {
				t.Errorf("member %d = %v, want nil", i, err)
			}
		}
		if !ran.Load() {
			t.Error("the second call's AfterCommit never ran")
		}
		ps := got.all()
		if len(ps) != 1 {
			t.Fatalf("OnCallbackPanic received %d reports, want 1", len(ps))
		}
		p := ps[0]
		if p.Hook != bolttable.HookAfterCommit || p.Label != "first" || p.Panic == nil || p.Panic.Value != "boom" || p.Panic.Trace == "" {
			t.Errorf("report = %+v, want AfterCommit, label first and the panic with a trace", p)
		}
	})
	t.Run("an OnCommit for the first change", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		var got panics
		var seen changes
		var afters atomic.Int64
		o := storeOptions()
		o.OnCallbackPanic = got.report
		o.OnCommit = func(ctx context.Context, c []bolttable.Change) {
			if keyOf(c[0]) == 1 {
				panic("first")
			}
			seen.onCommit(ctx, c)
		}
		db, users := callbackStore(t, o)
		count := func(context.Context) { afters.Add(1) }
		chs := joinInOrder(t, db, labelled(t, "a", "b"), afterCommit(users, 1, count), afterCommit(users, 2, count))
		for i, ch := range chs {
			if err := await(t, ch, "a member"); err != nil {
				t.Errorf("member %d = %v, want nil", i, err)
			}
		}
		if keys := seen.keys(); !slices.Equal(keys, []uint64{2}) || afters.Load() != 2 {
			t.Errorf("OnCommit returned for keys %v and %d AfterCommit functions ran, want [2] and both", keys, afters.Load())
		}
		if ps := got.all(); len(ps) != 1 || ps[0].Hook != bolttable.HookOnCommit || ps[0].Label != "a" {
			t.Errorf("reports = %+v, want one OnCommit report labelled a", ps)
		}
	})
	t.Run("an OnCommit calling Goexit for the first change", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		var got panics
		var seen changes
		o := storeOptions()
		o.OnCallbackPanic = got.report
		o.OnCommit = func(ctx context.Context, c []bolttable.Change) {
			if keyOf(c[0]) == 1 {
				runtime.Goexit()
			}
			seen.onCommit(ctx, c)
		}
		db, users := callbackStore(t, o)
		chs := joinInOrder(t, db, nil, putRow(users, 1, 1), putRow(users, 2, 2))
		for i, ch := range chs {
			if err := await(t, ch, "a member"); err != nil {
				t.Errorf("member %d = %v, want nil", i, err)
			}
		}
		if err := db.Update(t.Context(), putRow(users, 3, 3)); err != nil {
			t.Fatalf("the next commit: %v", err)
		}
		if keys := seen.keys(); !slices.Equal(keys, []uint64{2, 3}) {
			t.Errorf("OnCommit returned for keys %v, want [2 3]", keys)
		}
		ps := got.all()
		if len(ps) != 1 || ps[0].Hook != bolttable.HookOnCommit || ps[0].Panic == nil || ps[0].Panic.Value != (bolttable.Goexit{}) {
			t.Fatalf("reports = %+v, want one OnCommit report with Value Goexit{}", ps)
		}
		wantWriterFree(t, db)
	})
}

func TestAfterCommitGoexitWhoseDeferPanicsIsReported(t *testing.T) {
	rec, logger := newRecorder()
	o := storeOptions()
	o.Logger = logger
	db, users := callbackStore(t, o)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_ = db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := users.Put(tx, 1, &row{N: 1}); err != nil {
				return err
			}
			return tx.AfterCommit(func(context.Context) {
				defer func() { panic("deferred") }()
				runtime.Goexit()
			})
		})
	}()
	<-ended
	eventually(t, "the callback's report", func() bool { return len(panicked(rec)) == 1 })
}

func TestPanicInOnCallbackPanicIsLogged(t *testing.T) {
	rec, logger := newRecorder()
	o := storeOptions()
	o.Logger = logger
	o.OnCallbackPanic = func(context.Context, bolttable.CallbackPanic) { panic("handler " + storedMarker) }
	db, users := callbackStore(t, o)
	var next atomic.Bool
	err := db.Update(bolttable.WithLabel(t.Context(), "lbl"), func(tx *bolttable.Tx) error {
		if err := users.Put(tx, 1, &row{N: 1}); err != nil {
			return err
		}
		if err := tx.AfterCommit(func(context.Context) { panic("callback " + storedMarker) }); err != nil {
			return err
		}
		return tx.AfterCommit(func(context.Context) { next.Store(true) })
	})
	if err != nil {
		t.Fatalf("Update = %v, want nil", err)
	}
	if !next.Load() {
		t.Error("the callback after the panicking one never ran")
	}
	var lines []map[string]string
	for _, r := range rec.all() {
		if r.Message == "bolttable.callback.panicked" {
			t.Errorf("a callback.panicked line was logged beside the handler's: %v", attrs(r))
		}
		if r.Message != "bolttable.panic_handler.panicked" {
			continue
		}
		line := map[string]string{}
		for k, v := range attrs(r) {
			line[k] = v.String()
			if strings.Contains(v.String(), storedMarker) {
				t.Errorf("attribute %s holds a panic's value: %q", k, v.String())
			}
		}
		lines = append(lines, line)
	}
	if len(lines) != 1 {
		t.Fatalf("%d panic_handler.panicked lines, want 1", len(lines))
	}
	if l := lines[0]; l["code"] != "AfterCommit" || l["label"] != "lbl" || l["trace"] == "" {
		t.Errorf("line = %v, want code AfterCommit, label lbl and a trace", l)
	}
}

func TestPanicReporterReentrance(t *testing.T) {
	var db *bolttable.DB
	var users *bolttable.Table[uint64, row]
	inner := make(chan error, 1)
	o := storeOptions()
	o.OnCallbackPanic = func(ctx context.Context, _ bolttable.CallbackPanic) {
		inner <- db.Update(ctx, putRow(users, 9, 9))
	}
	db, users = callbackStore(t, o)
	var next atomic.Bool
	returnsWithin(t, "the delivery with a reentrant reporter", func() {
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := users.Put(tx, 1, &row{N: 1}); err != nil {
				return err
			}
			if err := tx.AfterCommit(func(context.Context) { panic("boom") }); err != nil {
				return err
			}
			return tx.AfterCommit(func(context.Context) { next.Store(true) })
		})
		if err != nil {
			t.Errorf("Update = %v, want nil", err)
		}
	})
	wantReentrant(t, <-inner, "Update")
	if !next.Load() {
		t.Error("the delivery did not finish")
	}
}

func TestCallbacksRunOnceInOrder(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	var got events
	o := storeOptions()
	o.OnCommit = func(_ context.Context, c []bolttable.Change) { got.add("commit %d", keyOf(c[0])) }
	db, users := callbackStore(t, o)
	after := func(name string) func(context.Context) { return func(context.Context) { got.add("after %s", name) } }
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := afterCommit(users, 1, after("1.0"))(tx); err != nil {
			return err
		}
		return tx.AfterCommit(after("1.1"))
	}); err != nil {
		t.Fatal(err)
	}
	for _, ch := range joinInOrder(t, db, nil, afterCommit(users, 2, after("2")), afterCommit(users, 3, after("3"))) {
		if err := await(t, ch, "a member"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := bolttable.TxPut(tx, []byte("raw"), []byte("v")); err != nil {
			return err
		}
		return tx.AfterCommit(after("raw"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), afterCommit(users, 4, after("4"))); err != nil {
		t.Fatal(err)
	}
	want := []string{"commit 1", "after 1.0", "after 1.1", "commit 2", "after 2", "commit 3", "after 3", "after raw", "commit 4", "after 4"}
	if g := got.all(); !slices.Equal(g, want) {
		t.Errorf("callbacks ran %q, want %q", g, want)
	}
}

type ctxKey struct{}

func TestCallbackContextOutlivesCaller(t *testing.T) {
	var got panics
	var commitCtx atomic.Value
	o := storeOptions()
	o.OnCallbackPanic = got.report
	o.OnCommit = func(ctx context.Context, _ []bolttable.Change) { commitCtx.Store(ctx) }
	db, users := callbackStore(t, o)
	ctx, cancel := context.WithCancel(context.WithValue(bolttable.WithLabel(t.Context(), "caller"), ctxKey{}, "v"))
	defer cancel()
	t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
		err := commit()
		cancel()
		return err
	}))
	var afterCtx context.Context
	err := db.Update(ctx, func(tx *bolttable.Tx) error {
		if err := users.Put(tx, 1, &row{N: 1}); err != nil {
			return err
		}
		if err := tx.AfterCommit(func(ctx context.Context) { afterCtx = ctx }); err != nil {
			return err
		}
		return tx.AfterCommit(func(context.Context) { panic("label") })
	})
	if err != nil {
		t.Fatalf("Update = %v, want nil: its commit preceded the cancellation", err)
	}
	for name, c := range map[string]context.Context{"OnCommit": commitCtx.Load().(context.Context), "AfterCommit": afterCtx} {
		if c == nil || c.Err() != nil || c.Value(ctxKey{}) != "v" {
			t.Errorf("%s's context: err %v, value %v; want live and carrying the caller's value", name, c.Err(), c.Value(ctxKey{}))
		}
	}
	if ps := got.all(); len(ps) != 1 || ps[0].Label != "caller" {
		t.Errorf("reports = %+v, want one carrying the caller's label", ps)
	}
}

func TestNoCallbacksForFailedRuns(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	var seen changes
	var afters atomic.Int64
	o := storeOptions()
	o.OnCommit = seen.onCommit
	db, users := callbackStore(t, o)
	count := func(context.Context) { afters.Add(1) }
	appErr := errors.New("app")
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		_ = afterCommit(users, 1, count)(tx)
		return appErr
	}); err != appErr {
		t.Fatalf("a failing fn = %v, want its error", err)
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		_ = afterCommit(users, 1, count)(tx)
		_ = users.Put(tx, 2, nil)
		return nil
	}); !errors.Is(err, bolttable.ErrMisuse) {
		t.Fatalf("a poisoned run = %v, want its fault", err)
	}
	var failedOnce atomic.Bool
	chs := joinInOrder(t, db, nil,
		afterCommit(users, 3, count),
		func(tx *bolttable.Tx) error {
			if failedOnce.CompareAndSwap(false, true) {
				return appErr
			}
			return afterCommit(users, 4, count)(tx)
		})
	for i, ch := range chs {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v, want nil", i, err)
		}
	}
	if n := afters.Load(); n != 2 {
		t.Errorf("%d AfterCommit functions ran after the group, want 2: the discarded run's never runs", n)
	}
	injected := errors.New("injected before the meta write")
	restore := bolttable.SetCommitHook(func(func() error) error { return injected })
	t.Cleanup(restore)
	err := db.Update(t.Context(), afterCommit(users, 5, count))
	restore()
	if !errors.Is(err, bolttable.ErrCommit) {
		t.Fatalf("a commit failing before its meta write = %v, want ErrCommit", err)
	}
	if n := afters.Load(); n != 2 {
		t.Errorf("%d AfterCommit functions ran, want 2", n)
	}
	if keys := seen.keys(); !slices.Equal(keys, []uint64{3, 4}) {
		t.Errorf("OnCommit received keys %v, want only the group's two changes", keys)
	}
	t.Run("an unknown commit", func(t *testing.T) {
		var f metaFault
		var seen changes
		db, users, _ := fencedStore(t, &f, &seen)
		f.armed.Store(true)
		var afters atomic.Int64
		wantUnknown(t, "the unknown commit", db.Update(t.Context(), afterCommit(users, 1, func(context.Context) { afters.Add(1) })))
		if n := afters.Load(); n != 0 {
			t.Errorf("%d AfterCommit functions ran, want none", n)
		}
		if got := seen.all(); len(got) != 0 {
			t.Errorf("OnCommit received %+v, want nothing", got)
		}
	})
}

// hasRow reports whether k is stored in tb.
func hasRow[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V], k K) bool {
	t.Helper()
	var found bool
	view(t, db, func(r *bolttable.ReadTx) {
		_, ok, err := tb.Get(r, k)
		if err != nil {
			t.Fatal(err)
		}
		found = ok
	})
	return found
}

func TestCloseWaitsForDelivery(t *testing.T) {
	var ran atomic.Int64
	o := storeOptions()
	o.OnCommit = func(context.Context, []bolttable.Change) { ran.Add(1) }
	db, users := callbackStore(t, o)
	started, release := make(chan struct{}), make(chan struct{})
	updated := make(chan error, 1)
	go func() {
		updated <- db.Update(t.Context(), afterCommit(users, 1, func(context.Context) {
			close(started)
			<-release
		}))
	}()
	await(t, started, "the blocking AfterCommit")
	closed := make(chan error, 1)
	go func() { closed <- db.Close(closeContext(t)) }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned %v while a delivery ran", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := await(t, closed, "Close"); err != nil {
		t.Errorf("Close = %v, want nil", err)
	}
	if err := await(t, updated, "Update"); err != nil {
		t.Errorf("Update = %v, want nil", err)
	}
	n := ran.Load()
	if err := db.Update(t.Context(), putRow(users, 2, 2)); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("Update after Close = %v, want ErrClosed", err)
	}
	if ran.Load() != n {
		t.Error("a callback ran after Close returned")
	}
}

func TestBatchLargerThanAnyQueueDeliversOnce(t *testing.T) {
	size, _ := bolttable.BatchBounds()
	t.Cleanup(bolttable.SetBatchBounds(size, time.Hour))
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	db, users := callbackStore(t, o)
	chs := make([]<-chan error, size)
	for i := range size {
		chs[i] = goBatch(t.Context(), db, putRow(users, uint64(i+1), i))
	}
	for _, ch := range chs {
		if err := await(t, ch, "a member"); err != nil {
			t.Fatal(err)
		}
	}
	keys := seen.keys()
	slices.Sort(keys)
	if len(keys) != size || len(slices.Compact(keys)) != size {
		t.Fatalf("%d changes delivered, want each of %d once", len(keys), size)
	}
}

func TestSlowCallbackDoesNotHoldTheWriter(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	started, release := make(chan struct{}), make(chan struct{})
	first, second := make(chan error, 1), make(chan error, 1)
	go func() {
		first <- db.Update(t.Context(), afterCommit(users, 1, func(context.Context) {
			close(started)
			<-release
		}))
	}()
	await(t, started, "the blocking AfterCommit")
	go func() { second <- db.Update(t.Context(), putRow(users, 2, 2)) }()
	ctx := watchContext(t)
	eventually(t, "the next Update's commit", func() bool {
		found := false
		_ = db.View(ctx, func(r *bolttable.ReadTx) error { _, found, _ = users.Get(r, 2); return nil })
		return found
	})
	close(release)
	for _, ch := range []chan error{first, second} {
		if err := await(t, ch, "an Update"); err != nil {
			t.Error(err)
		}
	}
}

func TestFailedCallReturnsAfterEarlierCallbacks(t *testing.T) {
	db, users := callbackStore(t, storeOptions())
	started, release := make(chan struct{}), make(chan struct{})
	var done atomic.Bool
	first := make(chan error, 1)
	go func() {
		first <- db.Update(t.Context(), afterCommit(users, 1, func(context.Context) {
			close(started)
			<-release
			done.Store(true)
		}))
	}()
	await(t, started, "the blocking AfterCommit")
	ctx, cancel := context.WithCancel(t.Context())
	if err := db.Update(ctx, func(tx *bolttable.Tx) error {
		cancel()
		return putRow(users, 3, 3)(tx)
	}); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled Update = %v, want context.Canceled at once", err)
	}
	appErr := errors.New("app")
	failed := make(chan error, 1)
	go func() { failed <- db.Update(t.Context(), func(*bolttable.Tx) error { return appErr }) }()
	select {
	case err := <-failed:
		t.Fatalf("the failing call returned %v before the earlier commit's callbacks ran", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := await(t, failed, "the failing call"); err != appErr || !done.Load() {
		t.Errorf("the failing call = %v (earlier callback done %v), want its error after the callback", err, done.Load())
	}
	if err := await(t, first, "the first call"); err != nil {
		t.Error(err)
	}
}

func TestWriteFromCallbackIsReentrant(t *testing.T) {
	var db *bolttable.DB
	var users *bolttable.Table[uint64, row]
	var got events
	try := func(hook string, ctx context.Context) {
		for _, w := range writers {
			err := w.w(ctx, db, putRow(users, 9, 9))
			if !errors.Is(err, bolttable.ErrReentrant) {
				got.add("%s %s = %v", hook, w.name, err)
			}
		}
		if err := db.View(ctx, viewNothing); err != nil {
			got.add("%s View = %v", hook, err)
		}
	}
	o := storeOptions()
	o.OnCommit = func(ctx context.Context, _ []bolttable.Change) { try("OnCommit", ctx) }
	db, users = callbackStore(t, o)
	returnsWithin(t, "writes from callbacks", func() {
		if err := db.Update(t.Context(), afterCommit(users, 1, func(ctx context.Context) { try("AfterCommit", ctx) })); err != nil {
			t.Error(err)
		}
	})
	if g := got.all(); len(g) != 0 {
		t.Errorf("callback calls answered %q, want ErrReentrant for writes and nil for View", g)
	}
}

func init() {
	txDoneCases = append(txDoneCases,
		txDoneCase{name: "Tx.AfterCommit", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			return tx.AfterCommit(func(context.Context) {})
		}},
	)
	laterMutations = append(laterMutations,
		laterMutation{name: "AfterCommit", call: func(_ *poisonStore, tx *bolttable.Tx) error {
			return tx.AfterCommit(func(context.Context) {})
		}},
	)
	poisonCases = append(poisonCases,
		poisonCase{name: "ErrMisuse from a nil AfterCommit", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, _ *poisonStore, tx *bolttable.Tx) error {
			return tx.AfterCommit(nil)
		}},
	)
	diagnosticsCases = append(diagnosticsCases,
		diagnosticsCase{"an AfterCommit and an OnCommit panic logged", func(t *testing.T) ([]error, []string) {
			rec, logger := newRecorder()
			o := storeOptions()
			o.Logger = logger
			o.OnCommit = func(context.Context, []bolttable.Change) { panic("change " + storedMarker) }
			db, users := callbackStore(t, o)
			err := db.Update(t.Context(), afterCommit(users, 1, func(context.Context) { panic(errors.New("row " + storedMarker)) }))
			var logged []string
			for _, r := range rec.all() {
				if r.Message != "bolttable.callback.panicked" {
					continue
				}
				for _, v := range attrs(r) {
					logged = append(logged, v.String())
				}
			}
			if err != nil {
				t.Errorf("Update = %v, want nil: a callback panic never changes the answer", err)
			}
			if len(logged) != 6 {
				t.Errorf("logged %q, want two callback.panicked lines", logged)
			}
			return nil, logged
		}},
	)
}

// TestDeliveryOrderMatchesCommitOrder mixes Update and Batch calls from 64
// goroutines. Each call's AfterCommit appends its row's NextID value, which
// rises in commit order, and the key OnCommit received just before it.
func TestDeliveryOrderMatchesCommitOrder(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(8, time.Millisecond))
	var (
		mu         sync.Mutex
		last       uint64
		ids, heard []uint64
	)
	o := storeOptions()
	o.OnCommit = func(_ context.Context, c []bolttable.Change) {
		mu.Lock()
		last = keyOf(c[0])
		mu.Unlock()
	}
	db, users := callbackStore(t, o)
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			err := writers[i%2].w(t.Context(), db, func(tx *bolttable.Tx) error {
				id, err := users.NextID(tx)
				if err != nil {
					return err
				}
				if err := users.Put(tx, id, &row{N: i}); err != nil {
					return err
				}
				return tx.AfterCommit(func(context.Context) {
					mu.Lock()
					ids, heard = append(ids, id), append(heard, last)
					mu.Unlock()
				})
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 64 {
		t.Fatalf("%d AfterCommit calls, want 64", len(ids))
	}
	if !slices.IsSorted(ids) || !slices.Equal(ids, heard) {
		t.Fatalf("AfterCommit saw NextID values %v after changes of keys %v, want the same, rising", ids, heard)
	}
}

// TestOnCommitNamesEachRecordOnce: a run's changes are the records it wrote
// or deleted, each once in the order first written, the ones a cascade
// deleted included, and Table.ParseKey reads their keys back.
func TestOnCommitNamesEachRecordOnce(t *testing.T) {
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	f := fixtureWith(t, o)
	note := append(u64(1), 'x')
	for _, c := range []struct {
		name string
		run  func(tx *bolttable.Tx) error
		want []bolttable.Change // nil: no call at all
	}{
		{"two puts of one record around another", func(tx *bolttable.Tx) error {
			return errors.Join(
				f.users.Put(tx, 1, &user{Name: "a"}), f.notes.Put(tx, note, &user{Name: "n"}), f.users.Put(tx, 1, &user{Name: "b"}))
		}, []bolttable.Change{{Table: "app.users", Key: u64(1)}, {Table: "app.notes", Key: note}}},
		{"an unchanged put", func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "b"}) }, nil},
		{"a delete of no record", func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 9); return err }, nil},
		{"a delete that cascades", func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err },
			[]bolttable.Change{{Table: "app.users", Key: u64(1)}, {Table: "app.notes", Key: note}}},
		{"a put and a delete of one record", func(tx *bolttable.Tx) error {
			_, err := f.users.Delete(tx, 2)
			return errors.Join(err, f.users.Put(tx, 2, &user{Name: "c"}), func() error { _, err := f.users.Delete(tx, 2); return err }())
		}, []bolttable.Change{{Table: "app.users", Key: u64(2)}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := len(seen.all())
			if err := f.db.Update(t.Context(), c.run); err != nil {
				t.Fatal(err)
			}
			got := seen.all()[before:]
			if c.want == nil {
				if len(got) != 0 {
					t.Errorf("OnCommit received %+v, want no call", got)
				}
				return
			}
			if len(got) != 1 || !slices.EqualFunc(got[0], c.want, sameChange) {
				t.Errorf("OnCommit received %+v, want one call with %+v", got, c.want)
			}
		})
	}
	first := seen.all()[0]
	if first[0].Table != f.users.ID() || first[1].Table != f.notes.ID() {
		t.Fatalf("the changes name %q and %q, want Table.ID's %q and %q", first[0].Table, first[1].Table, f.users.ID(), f.notes.ID())
	}
	if k, err := f.users.ParseKey(first[0].Key); err != nil || k != 1 {
		t.Errorf("ParseKey of the user's change = %d, %v, want 1", k, err)
	}
	if k, err := f.notes.ParseKey(first[1].Key); err != nil || !bytes.Equal(k, note) {
		t.Errorf("ParseKey of the note's change = %x, %v, want %x", k, err, note)
	}
}

func sameChange(a, b bolttable.Change) bool { return a.Table == b.Table && bytes.Equal(a.Key, b.Key) }

// TestOnCommitRunsPerRunOnceDurable: each run of a group gets its own call,
// after the engine's Commit returned and before the run's AfterCommit, in
// join order, and a member that ran alone comes after its group.
func TestOnCommitRunsPerRunOnceDurable(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	var got events
	var syncs *syncSeam
	o := storeOptions()
	o.OnCommit = func(_ context.Context, c []bolttable.Change) {
		_, returned, _ := syncs.counts()
		got.add("%d after %d Commits", keyOf(c[0]), returned)
	}
	db, users, path := callbackStoreAt(t, o)
	syncs = countSyncs(t, path)
	after := func(k uint64) func(*bolttable.Tx) error {
		return afterCommit(users, k, func(context.Context) { got.add("after %d", k) })
	}
	var failed atomic.Bool
	for i, ch := range joinInOrder(t, db, nil, after(10), func(tx *bolttable.Tx) error {
		if failed.CompareAndSwap(false, true) {
			return errors.New("app")
		}
		return after(11)(tx)
	}, after(12)) {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v, want nil", i, err)
		}
	}
	if err := db.Update(t.Context(), after(13)); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"10 after 1 Commits", "after 10", "12 after 1 Commits", "after 12",
		"11 after 2 Commits", "after 11", "13 after 3 Commits", "after 13",
	}
	if g := got.all(); !slices.Equal(g, want) {
		t.Errorf("delivery %q, want %q", g, want)
	}
}

// TestTableKeyRoundTrip: ParseKey answers the key each library codec stored,
// and refuses bytes that are no key with a *CorruptError.
func TestTableKeyRoundTrip(t *testing.T) {
	when := time.Unix(1, 5).UTC()
	keyRoundTrip(t, bolttable.Uint64Key{}, 7, eq[uint64])
	keyRoundTrip(t, bolttable.Int64Key{}, -7, eq[int64])
	keyRoundTrip(t, bolttable.StringKey{}, "a\x00b", eq[string])
	keyRoundTrip(t, bolttable.BytesKey{}, []byte{0, 1}, bytes.Equal)
	keyRoundTrip(t, bolttable.TimeKey{}, when, time.Time.Equal)
	users := newFixture(t).users
	_, err := users.ParseKey([]byte{1, 2, 3})
	wantCorrupt(t, "ParseKey of three bytes", err, bolttable.CorruptRowKey, "", "")
	if _, err := (*bolttable.Table[uint64, user])(nil).ParseKey(u64(1)); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("ParseKey of a nil table = %v, want ErrMisuse", err)
	}
}

func keyRoundTrip[K any](t *testing.T, kc bolttable.KeyCodec[K], k K, equal func(a, b K) bool) {
	t.Helper()
	tb := bolttable.Must(bolttable.DefineTable(codecNamespace(t), "keys", kc, rowCodec(), bolttable.TableOptions{ID: "app.keys"}))
	stored := kc.AppendKey(nil, k)
	if got, err := tb.ParseKey(stored); err != nil || !equal(got, k) {
		t.Errorf("%T: ParseKey(%x) = %v, %v, want %v", kc, stored, got, err, k)
	}
}
