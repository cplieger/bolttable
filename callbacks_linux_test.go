package bolttable_test

import (
	"context"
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

// changes records every Change an OnCommit received.
type changes struct {
	mu   sync.Mutex
	list []bolttable.Change
}

func (c *changes) onCommit(_ context.Context, ch bolttable.Change) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.list = append(c.list, ch)
}

func (c *changes) all() []bolttable.Change {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.list)
}

func (c *changes) revs() []uint64 {
	var out []uint64
	for _, ch := range c.all() {
		out = append(out, ch.Rev)
	}
	return out
}

// silentStore is a store with table app.users (non-silent, prefix u),
// app.audit (Silent, prefix a), app.parents (Silent, prefix s) whose
// cascade reaches app.kids (non-silent, prefix k).
type silentStore struct {
	db      *bolttable.DB
	users   *bolttable.Table[uint64, row]
	audit   *bolttable.Table[uint64, row]
	parents *bolttable.Table[uint64, row]
	kids    *bolttable.Table[[]byte, row]
	path    string
}

func newSilentStore(t *testing.T, o bolttable.Options) *silentStore {
	t.Helper()
	s := &silentStore{}
	s.db, s.path = createWith(t, o, func(ns *bolttable.Namespace) {
		var err error
		if s.users, err = bolttable.DefineTable(ns, 'u', "users", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.users"}); err != nil {
			t.Fatal(err)
		}
		if s.audit, err = bolttable.DefineTable(ns, 'a', "audit", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.audit", Silent: true}); err != nil {
			t.Fatal(err)
		}
		if s.parents, err = bolttable.DefineTable(ns, 's', "parents", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.parents", Silent: true}); err != nil {
			t.Fatal(err)
		}
		if s.kids, err = bolttable.DefineTable(ns, 'k', "kids", bolttable.BytesKey{}, rowCodec(), bolttable.TableOptions{ID: "app.kids"}); err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineCascadePrefix(s.parents, s.kids, "kids", u64, cascadeOptions[uint64, []byte, row]())
		mustCascade(t, err)
	})
	return s
}

// withOp binds an Op before fn runs, so a Stamp inside the run works.
func withOp(fn func(*bolttable.Tx) error) func(*bolttable.Tx) error {
	return func(tx *bolttable.Tx) error {
		if err := tx.SetOp(bolttable.Op{Now: time.Now()}); err != nil {
			return err
		}
		return fn(tx)
	}
}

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
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) { return bolttable.Create(t.Context(), path, s, o, nil) })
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
		if p.Hook != bolttable.HookAfterCommit || p.Rev != 1 || p.Label != "first" || p.Panic == nil || p.Panic.Value != "boom" || p.Panic.Trace == "" {
			t.Errorf("report = %+v, want AfterCommit, revision 1, label first and the panic with a trace", p)
		}
	})
	t.Run("an OnCommit for the first change", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		var got panics
		var seen changes
		var afters atomic.Int64
		o := storeOptions()
		o.OnCallbackPanic = got.report
		o.OnCommit = func(ctx context.Context, c bolttable.Change) {
			if c.Rev == 1 {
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
		if revs := seen.revs(); !slices.Equal(revs, []uint64{2}) || afters.Load() != 2 {
			t.Errorf("OnCommit returned for %v and %d AfterCommit functions ran, want [2] and both", revs, afters.Load())
		}
		if ps := got.all(); len(ps) != 1 || ps[0].Hook != bolttable.HookOnCommit || ps[0].Rev != 1 || ps[0].Label != "a" {
			t.Errorf("reports = %+v, want one OnCommit report for revision 1 labelled a", ps)
		}
	})
	t.Run("an OnCommit calling Goexit for the first change", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		var got panics
		var seen changes
		o := storeOptions()
		o.OnCallbackPanic = got.report
		o.OnCommit = func(ctx context.Context, c bolttable.Change) {
			if c.Rev == 1 {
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
		if revs := seen.revs(); !slices.Equal(revs, []uint64{2, 3}) {
			t.Errorf("OnCommit returned for %v, want [2 3]", revs)
		}
		ps := got.all()
		if len(ps) != 1 || ps[0].Hook != bolttable.HookOnCommit || ps[0].Rev != 1 || ps[0].Panic == nil || ps[0].Panic.Value != (bolttable.Goexit{}) {
			t.Fatalf("reports = %+v, want one OnCommit report for revision 1 with Value Goexit{}", ps)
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
	if l := lines[0]; l["code"] != "AfterCommit" || l["rev"] != "1" || l["label"] != "lbl" || l["trace"] == "" {
		t.Errorf("line = %v, want code AfterCommit, rev 1, label lbl and a trace", l)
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

func TestCallbacksRunOnceInRevisionOrder(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	var got events
	o := storeOptions()
	o.OnCommit = func(_ context.Context, c bolttable.Change) { got.add("commit %d", c.Rev) }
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
		return tx.AfterCommit(after("silent"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), afterCommit(users, 4, after("4"))); err != nil {
		t.Fatal(err)
	}
	want := []string{"commit 1", "after 1.0", "after 1.1", "commit 2", "after 2", "commit 3", "after 3", "after silent", "commit 4", "after 4"}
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
	o.OnCommit = func(ctx context.Context, _ bolttable.Change) { commitCtx.Store(ctx) }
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
	if revs := seen.revs(); !slices.Equal(revs, []uint64{1, 2}) {
		t.Errorf("OnCommit received %v, want only the group's two changes", revs)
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
		if got := seen.all(); len(got) != 1 || got[0].Reserved == nil || got[0].Reserved.Kind != bolttable.ReservedGap {
			t.Errorf("OnCommit received %+v, want only the gap change", got)
		}
	})
}

func TestBeforeCommitRules(t *testing.T) {
	var hook atomic.Pointer[func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error)]
	var calls atomic.Int64
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	o.BeforeCommit = func(tx *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		calls.Add(1)
		if h := hook.Load(); h != nil {
			return (*h)(tx, p)
		}
		return p.Touched, nil
	}
	s := newSilentStore(t, o)
	set := func(h func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error)) {
		if h == nil {
			hook.Store(nil)
			return
		}
		hook.Store(&h)
	}
	sub := func(k uint64) bolttable.Subject {
		v, err := s.users.Subject(k)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	t.Run("once per revision-reserving run, never otherwise", func(t *testing.T) {
		set(nil)
		calls.Store(0)
		var p bolttable.Pending
		set(func(_ *bolttable.Tx, got *bolttable.Pending) ([]bolttable.Subject, error) {
			p = *got
			return got.Touched, nil
		})
		if err := s.db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := s.users.Put(tx, 1, &row{N: 1}); err != nil {
				return err
			}
			return tx.Mark("m")
		}); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 || p.Rev == 0 || len(p.Touched) != 1 || string(p.Touched[0]) != string(sub(1)) || !slices.Equal(p.Marks, []string{"m"}) {
			t.Errorf("%d calls with %+v, want one with the run's revision, subject and mark", calls.Load(), p)
		}
		if err := s.db.Update(t.Context(), putRow(s.audit, 1, 1)); err != nil {
			t.Fatal(err)
		}
		if err := s.db.Update(t.Context(), putRow(s.users, 1, 1)); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 1 {
			t.Errorf("%d calls after a silent-only and a byte-identical run, want still 1", calls.Load())
		}
	})
	t.Run("silent writes, NextID, Mark, Stamp and AfterCommit work inside it", func(t *testing.T) {
		var ran atomic.Bool
		set(func(tx *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
			if err := s.audit.Put(tx, 7, &row{N: 7}); err != nil {
				return nil, err
			}
			if _, err := s.audit.NextID(tx); err != nil {
				return nil, err
			}
			if err := tx.Mark("inside"); err != nil {
				return nil, err
			}
			if _, err := tx.Stamp(); err != nil {
				return nil, err
			}
			return p.Touched, tx.AfterCommit(func(context.Context) { ran.Store(true) })
		})
		if err := s.db.Update(t.Context(), withOp(putRow(s.users, 2, 2))); err != nil {
			t.Fatalf("Update = %v, want nil", err)
		}
		last := seen.all()[len(seen.all())-1]
		if !ran.Load() || !slices.Contains(last.Marks, "inside") {
			t.Errorf("AfterCommit ran %v, change marks %v; want it run and the mark recorded", ran.Load(), last.Marks)
		}
	})
	refusals := []struct {
		inside func(tx *bolttable.Tx) error
		name   string
	}{
		{name: "a non-silent write", inside: putRow(s.users, 50, 50)},
		{name: "a cascade reaching a non-silent table", inside: func(tx *bolttable.Tx) error {
			_, err := s.parents.Delete(tx, 1)
			return err
		}},
		{name: "NextID on a non-silent table", inside: func(tx *bolttable.Tx) error {
			_, err := s.users.NextID(tx)
			return err
		}},
		{name: "Touch", inside: func(tx *bolttable.Tx) error { return tx.Touch(sub(1)) }},
	}
	if err := s.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		set(nil)
		if err := s.parents.Put(tx, 1, &row{N: 1}); err != nil {
			return err
		}
		return s.kids.Put(tx, append(u64(1), 'x'), &row{N: 1})
	}); err != nil {
		t.Fatal(err)
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) {
			var inner error
			set(func(tx *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
				inner = c.inside(tx)
				return p.Touched, nil
			})
			err := s.db.Update(t.Context(), putRow(s.users, 60, 60))
			if !errors.Is(inner, bolttable.ErrMisuse) || !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("inside %v, Update %v; want both ErrMisuse", inner, err)
			}
			if hasRow(t, s.db, s.users, 60) {
				t.Error("the failed run stored its row")
			}
		})
	}
	t.Run("its returned subjects replace Touched", func(t *testing.T) {
		set(func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) {
			return []bolttable.Subject{sub(99), sub(98), sub(99)}, nil
		})
		if err := s.db.Update(t.Context(), putRow(s.users, 3, 3)); err != nil {
			t.Fatal(err)
		}
		last := seen.all()[len(seen.all())-1]
		if len(last.Subjects) != 2 || string(last.Subjects[0]) != string(sub(99)) || string(last.Subjects[1]) != string(sub(98)) {
			t.Errorf("change subjects %q, want the returned ones, each once", last.Subjects)
		}
	})
	t.Run("a returned subject that breaks the rules", func(t *testing.T) {
		bad, err := s.audit.Subject(1)
		if err != nil {
			t.Fatal(err)
		}
		set(func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) {
			return []bolttable.Subject{bad}, nil
		})
		if err := s.db.Update(t.Context(), putRow(s.users, 61, 61)); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Update = %v, want ErrMisuse", err)
		}
		if hasRow(t, s.db, s.users, 61) {
			t.Error("the failed run stored its row")
		}
	})
	t.Run("its error rolls back and is returned as is", func(t *testing.T) {
		appErr := errors.New("app")
		set(func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) { return nil, appErr })
		if err := s.db.Update(t.Context(), putRow(s.users, 62, 62)); err != appErr {
			t.Errorf("Update = %v, want the hook's error as is", err)
		}
		if hasRow(t, s.db, s.users, 62) {
			t.Error("the failed run stored its row")
		}
	})
	t.Run("a panic reaches an Update's caller", func(t *testing.T) {
		set(func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) { panic("hook") })
		func() {
			defer func() {
				if v := recover(); v != "hook" {
					t.Errorf("recovered %v, want the hook's panic", v)
				}
			}()
			_ = s.db.Update(t.Context(), putRow(s.users, 63, 63))
		}()
		set(nil)
		if err := s.db.Update(t.Context(), putRow(s.users, 64, 64)); err != nil {
			t.Errorf("the next Update = %v, want nil", err)
		}
	})
	t.Run("a panic makes a group member run alone", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		var panicked atomic.Bool
		set(func(_ *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
			if slices.ContainsFunc(p.Touched, func(x bolttable.Subject) bool { return string(x) == string(sub(70)) }) && panicked.CompareAndSwap(false, true) {
				panic("member")
			}
			return p.Touched, nil
		})
		chs := joinInOrder(t, s.db, nil, putRow(s.users, 70, 70), putRow(s.users, 71, 71))
		for i, ch := range chs {
			if err := await(t, ch, "a member"); err != nil {
				t.Errorf("member %d = %v, want nil after its solo run", i, err)
			}
		}
		if !hasRow(t, s.db, s.users, 70) || !hasRow(t, s.db, s.users, 71) {
			t.Error("a member's row is missing")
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

func TestPendingRemovedForCascades(t *testing.T) {
	var parents *bolttable.Table[uint64, row]
	var kids, grand *bolttable.Table[[]byte, row]
	define := func(ns *bolttable.Namespace) {
		var err error
		if parents, err = bolttable.DefineTable(ns, 'p', "parents", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.parents"}); err != nil {
			t.Fatal(err)
		}
		if kids, err = bolttable.DefineTable(ns, 'k', "kids", bolttable.BytesKey{}, rowCodec(), bolttable.TableOptions{ID: "app.kids"}); err != nil {
			t.Fatal(err)
		}
		if grand, err = bolttable.DefineTable(ns, 'g', "grand", bolttable.BytesKey{}, rowCodec(), bolttable.TableOptions{ID: "app.grand", Silent: true}); err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineCascadePrefix(parents, kids, "kids", u64, cascadeOptions[uint64, []byte, row]())
		mustCascade(t, err)
		_, err = bolttable.DefineCascadePrefix(kids, grand, "grand", func(k []byte) []byte { return k }, cascadeOptions[[]byte, []byte, row]())
		mustCascade(t, err)
	}
	seed := func(t *testing.T, db *bolttable.DB) {
		t.Helper()
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			for _, err := range []error{
				parents.Put(tx, 1, &row{N: 1}),
				kids.Put(tx, append(u64(1), 'a'), &row{N: 2}),
				kids.Put(tx, append(u64(1), 'b'), &row{N: 3}),
				grand.Put(tx, append(u64(1), 'a', 'x'), &row{N: 4}),
			} {
				if err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	var removed []bolttable.Removed
	o := storeOptions()
	o.BeforeCommit = func(_ *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		removed = p.Removed
		return p.Touched, nil
	}
	db, _ := createWith(t, o, define)
	seed(t, db)
	var copies int
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		_, err := parents.Delete(tx, 1)
		copies = bolttable.PendingRemoved(tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	want := []struct {
		table string
		key   []byte
		n     int
	}{{"app.kids", append(u64(1), 'a'), 2}, {"app.kids", append(u64(1), 'b'), 3}, {"app.grand", append(u64(1), 'a', 'x'), 4}}
	if len(removed) != len(want) || copies != len(want) {
		t.Fatalf("Removed = %+v (%d copies), want the three children", removed, copies)
	}
	for i, w := range want {
		r := removed[i]
		if r.Table != w.table || string(r.Key) != string(w.key) || string(r.Old) != fmt.Sprintf(`{"n":%d}`, w.n) || r.Cause != bolttable.RemovedByCascade || r.Root != "app.parents" || r.Header {
			t.Errorf("Removed[%d] = %+v, want %s %x holding n %d, by cascade from app.parents", i, r, w.table, w.key, w.n)
		}
	}
	k, v, err := kids.DecodeRemoved(removed[0])
	if err != nil || string(k) != string(want[0].key) || v == nil || v.N != 2 {
		t.Fatalf("DecodeRemoved = %x, %v, %v; want the first child", k, v, err)
	}
	k[0], v.N = 0xff, 0
	if k2, v2, _ := kids.DecodeRemoved(removed[0]); k2[0] == 0xff || v2.N != 2 {
		t.Error("DecodeRemoved answers values shared with an earlier call")
	}
	if _, _, err := grand.DecodeRemoved(removed[0]); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("DecodeRemoved of another table's Removed = %v, want ErrMisuse", err)
	}
	header := removed[0]
	header.Header = true
	if _, _, err := kids.DecodeRemoved(header); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("DecodeRemoved of a header = %v, want ErrMisuse", err)
	}
	bad := removed[0]
	bad.Old = []byte("{not json")
	if _, _, err := kids.DecodeRemoved(bad); !errors.As(err, new(*bolttable.CorruptError)) {
		t.Errorf("DecodeRemoved of bytes that do not decode = %v, want a *CorruptError", err)
	}
	t.Run("DeleteDamaged's children", func(t *testing.T) {
		removed = nil
		seed(t, db)
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return bolttable.PutRawRow(tx, parents, u64(1), []byte("{bad")) }); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			_, err := parents.DeleteDamaged(tx, 1)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if len(removed) != 3 || removed[0].Root != "app.parents" {
			t.Errorf("Removed = %+v, want the damaged row's three children and not the row", removed)
		}
	})
	t.Run("nothing is copied without BeforeCommit", func(t *testing.T) {
		plain, _ := createWith(t, storeOptions(), define)
		seed(t, plain)
		copies = -1
		if err := plain.Update(t.Context(), func(tx *bolttable.Tx) error {
			_, err := parents.Delete(tx, 1)
			copies = bolttable.PendingRemoved(tx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if copies != 0 {
			t.Errorf("%d rows copied with no BeforeCommit, want none", copies)
		}
	})
}

func TestMarkTouchAfterCommitAnswers(t *testing.T) {
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	f := fixtureWith(t, o)
	s1, err := f.users.Subject(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.db.Update(t.Context(), func(tx *bolttable.Tx) error { return tx.Mark("alone") }); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for _, err := range []error{tx.Mark("m"), tx.Mark("m"), tx.Touch(s1), tx.Touch(s1), f.users.Put(tx, 1, &user{Name: "a"})} {
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	got := seen.all()
	if len(got) != 2 || !slices.Equal(got[0].Marks, []string{"alone"}) || len(got[0].Subjects) != 0 || got[0].Reserved != nil {
		t.Fatalf("changes = %+v, want a mark alone to reserve a revision", got)
	}
	if !slices.Equal(got[1].Marks, []string{"m"}) || len(got[1].Subjects) != 1 || string(got[1].Subjects[0]) != string(s1) {
		t.Errorf("change = %+v, want the mark and the subject once each", got[1])
	}
	for name, call := range map[string]func(tx *bolttable.Tx) error{
		"Mark of an empty name":  func(tx *bolttable.Tx) error { return tx.Mark("") },
		"Touch of a bad subject": func(tx *bolttable.Tx) error { return tx.Touch(bolttable.Subject("u")) },
		"AfterCommit of nil":     func(tx *bolttable.Tx) error { return tx.AfterCommit(nil) },
	} {
		t.Run(name, func(t *testing.T) {
			var inner, poison error
			err := f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				inner = call(tx)
				poison = tx.Err()
				return nil
			})
			if !errors.Is(inner, bolttable.ErrMisuse) || poison != inner || err != inner {
				t.Errorf("call %v, Err %v, Update %v; want ErrMisuse, the poison, answered by Update", inner, poison, err)
			}
		})
	}
}

func TestCloseWaitsForDelivery(t *testing.T) {
	var ran atomic.Int64
	o := storeOptions()
	o.OnCommit = func(context.Context, bolttable.Change) { ran.Add(1) }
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
	revs := seen.revs()
	if len(revs) != size {
		t.Fatalf("%d changes delivered, want %d", len(revs), size)
	}
	for i, r := range revs {
		if r != uint64(i+1) {
			t.Fatalf("change %d has revision %d, want %d: each once, in order", i, r, i+1)
		}
	}
}

func TestCallbacksRunInCommitOrder(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(4, time.Millisecond))
	var seen changes
	o := storeOptions()
	o.OnCommit = seen.onCommit
	db, users := callbackStore(t, o)
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			w := writers[i%2].w
			if err := w(t.Context(), db, putRow(users, uint64(i+1), i)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	revs := seen.revs()
	for i, r := range revs {
		if r != uint64(i+1) {
			t.Fatalf("OnCommit received %v, want revisions 1 to %d in order", revs, len(revs))
		}
	}
	if len(revs) != 40 {
		t.Errorf("%d changes, want 40", len(revs))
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
	o.OnCommit = func(ctx context.Context, _ bolttable.Change) { try("OnCommit", ctx) }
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

func TestStampInBeforeCommit(t *testing.T) {
	var stamp time.Time
	o := storeOptions()
	var s *silentStore
	o.BeforeCommit = func(tx *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		if err := s.audit.Put(tx, 1, &row{N: 1}); err != nil {
			return nil, err
		}
		var err error
		stamp, err = tx.Stamp()
		return p.Touched, err
	}
	s = newSilentStore(t, o)
	if err := s.db.Update(t.Context(), withOp(putRow(s.users, 1, 1))); err != nil {
		t.Fatal(err)
	}
	view(t, s.db, func(r *bolttable.ReadTx) {
		head, ok, err := r.StampHead()
		if err != nil || !ok || !head.Equal(stamp) {
			t.Errorf("StampHead = %v, %v, %v; want the hook's stamp %v", head, ok, err, stamp)
		}
	})
	if !hasRow(t, s.db, s.audit, 1) {
		t.Error("the hook's silent row was not committed")
	}
}

func init() {
	txDoneCases = append(txDoneCases,
		txDoneCase{name: "Tx.Mark", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error { return tx.Mark("m") }},
		txDoneCase{name: "Tx.Touch", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			s, err := f.users.Subject(1)
			if err != nil {
				return err
			}
			return tx.Touch(s)
		}},
		txDoneCase{name: "Tx.AfterCommit", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			return tx.AfterCommit(func(context.Context) {})
		}},
	)
	laterMutations = append(laterMutations,
		laterMutation{name: "Mark", call: func(_ *poisonStore, tx *bolttable.Tx) error { return tx.Mark("m") }},
		laterMutation{name: "Touch", call: func(s *poisonStore, tx *bolttable.Tx) error {
			sub, err := s.users.Subject(1)
			if err != nil {
				return err
			}
			return tx.Touch(sub)
		}},
		laterMutation{name: "AfterCommit", call: func(_ *poisonStore, tx *bolttable.Tx) error {
			return tx.AfterCommit(func(context.Context) {})
		}},
	)
	poisonCases = append(poisonCases,
		poisonCase{name: "ErrMisuse from an empty mark", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, _ *poisonStore, tx *bolttable.Tx) error {
			return tx.Mark("")
		}},
		poisonCase{name: "ErrMisuse from a Touch of an undeclared prefix", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, _ *poisonStore, tx *bolttable.Tx) error {
			return tx.Touch(bolttable.Subject("?x"))
		}},
		poisonCase{name: "ErrMisuse from a nil AfterCommit", want: wantIs(bolttable.ErrMisuse), fault: func(_ *testing.T, _ *poisonStore, tx *bolttable.Tx) error {
			return tx.AfterCommit(nil)
		}},
	)
	diagnosticsCases = append(diagnosticsCases,
		diagnosticsCase{"an AfterCommit and an OnCommit panic logged", func(t *testing.T) ([]error, []string) {
			rec, logger := newRecorder()
			o := storeOptions()
			o.Logger = logger
			o.OnCommit = func(context.Context, bolttable.Change) { panic("change " + storedMarker) }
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
			if len(logged) != 8 {
				t.Errorf("logged %q, want two callback.panicked lines", logged)
			}
			return nil, logged
		}},
	)
	subjectRuleCases = append(subjectRuleCases, touchRuleCases()...)
}

// touchRuleCases are TestSubjectRules' Touch and BeforeCommit arms.
func touchRuleCases() []subjectRuleCase {
	touch := func(subject func(s *silentStore) bolttable.Subject) func(t *testing.T) error {
		return func(t *testing.T) error {
			s := newSilentStore(t, storeOptions())
			var inner error
			err := s.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				inner = tx.Touch(subject(s))
				if inner != nil && tx.Err() != inner {
					t.Errorf("Touch answered %v but left Err %v, want it poisoned", inner, tx.Err())
				}
				return nil
			})
			if inner != nil && err != inner {
				t.Errorf("Update = %v, want the poison %v", err, inner)
			}
			return inner
		}
	}
	returned := func(subject func(s *silentStore) bolttable.Subject) func(t *testing.T) error {
		return func(t *testing.T) error {
			var s *silentStore
			o := storeOptions()
			o.BeforeCommit = func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) {
				return []bolttable.Subject{subject(s)}, nil
			}
			s = newSilentStore(t, o)
			return s.db.Update(t.Context(), putRow(s.users, 1, 1))
		}
	}
	silent := func(s *silentStore) bolttable.Subject { return bolttable.Subject{'a', 0, 0, 0, 0, 0, 0, 0, 1} }
	undeclared := func(*silentStore) bolttable.Subject { return bolttable.Subject("zz") }
	bare := func(*silentStore) bolttable.Subject { return bolttable.Subject("u") }
	over := func(*silentStore) bolttable.Subject { return append(bolttable.Subject("u"), make([]byte, 32769)...) }
	absent := func(*silentStore) bolttable.Subject { return bolttable.Subject{'u', 0, 0, 0, 0, 0, 0, 0, 77} }
	return []subjectRuleCase{
		{name: "Touch of a Silent table's prefix", want: bolttable.ErrMisuse, run: touch(silent)},
		{name: "Touch of an undeclared prefix", want: bolttable.ErrMisuse, run: touch(undeclared)},
		{name: "Touch of a prefix with no remainder", want: bolttable.ErrMisuse, run: touch(bare)},
		{name: "Touch of a remainder over the engine's key limit", want: bolttable.ErrMisuse, run: touch(over)},
		{name: "Touch of an absent row", run: touch(absent)},
		{name: "BeforeCommit returning a Silent table's prefix", want: bolttable.ErrMisuse, run: returned(silent)},
		{name: "BeforeCommit returning an undeclared prefix", want: bolttable.ErrMisuse, run: returned(undeclared)},
		{name: "BeforeCommit returning a prefix with no remainder", want: bolttable.ErrMisuse, run: returned(bare)},
		{name: "BeforeCommit returning an absent row", run: returned(absent)},
	}
}

// TestDeliveryOrderMatchesCommitOrder mixes Update and Batch calls from 64
// goroutines. Each call's AfterCommit, which runs in commit order, appends
// its row's NextID value and the revision OnCommit delivered just before
// it, and both sequences increase.
func TestDeliveryOrderMatchesCommitOrder(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(8, time.Millisecond))
	var (
		mu        sync.Mutex
		lastRev   uint64
		ids, revs []uint64
	)
	o := storeOptions()
	o.OnCommit = func(_ context.Context, c bolttable.Change) {
		mu.Lock()
		lastRev = c.Rev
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
					ids, revs = append(ids, id), append(revs, lastRev)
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
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] || revs[i] <= revs[i-1] {
			t.Fatalf("AfterCommit saw NextID values %v and revisions %v, want both increasing", ids, revs)
		}
	}
}
