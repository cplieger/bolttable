package bolttable_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

var errInjectedRead = errors.New("injected read fault")

// readFaults is a Faults.Read that records every ask with its context and
// fails the asks fail selects; fail gets each ask's ordinal among the
// recorded asks of its Call, from 1.
type readFaults struct {
	fail  func(r bolttabletest.Read, n int) bool
	asked []bolttabletest.Read
	ctxs  []context.Context
	mu    sync.Mutex
}

func (rf *readFaults) read(ctx context.Context, r bolttabletest.Read) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.asked = append(rf.asked, r)
	rf.ctxs = append(rf.ctxs, ctx)
	if rf.fail != nil && rf.fail(r, len(rf.of(r.Call))) {
		return errInjectedRead
	}
	return nil
}

// failing starts a phase: it forgets the asks recorded so far and fails
// the asks fail selects from now on.
func (rf *readFaults) failing(fail func(r bolttabletest.Read, n int) bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.fail, rf.asked, rf.ctxs = fail, nil, nil
}

// of answers the asks of call; no read may run meanwhile.
func (rf *readFaults) of(call string) []bolttabletest.Read {
	var out []bolttabletest.Read
	for _, r := range rf.asked {
		if r.Call == call {
			out = append(out, r)
		}
	}
	return out
}

func failCall(call string) func(bolttabletest.Read, int) bool {
	return func(r bolttabletest.Read, _ int) bool { return r.Call == call }
}

func failNth(call string, n int) func(bolttabletest.Read, int) bool {
	return func(r bolttabletest.Read, i int) bool { return r.Call == call && i == n }
}

func faultedOptions(rf *readFaults) bolttable.Options {
	return bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Read: rf.read})
}

func faultedFixture(t *testing.T, rf *readFaults) *fixture {
	t.Helper()
	f := fixtureWith(t, faultedOptions(rf))
	for k, v := range seedRows {
		mustPut(t, f, k, v)
	}
	stampOnce(t, f.db, stampBase)
	return f
}

func wantReadFault(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrReadFault) || !errors.Is(err, errInjectedRead) {
		t.Errorf("err = %v, want ErrReadFault wrapping the injected error", err)
	}
}

func wantAsks(t *testing.T, rf *readFaults, want bolttabletest.Read, n int) {
	t.Helper()
	if len(rf.asked) != n || slices.ContainsFunc(rf.asked, func(r bolttabletest.Read) bool { return r != want }) {
		t.Errorf("asks %+v, want %d of %+v", rf.asked, n, want)
	}
}

// wantContexts fails the test unless ctxs, the contexts of a phase's asks,
// are all ctx.
func wantContexts(t *testing.T, ctxs []context.Context, ctx context.Context) {
	t.Helper()
	if len(ctxs) == 0 || slices.ContainsFunc(ctxs, func(c context.Context) bool { return c != ctx }) {
		t.Error("the hook did not get the transaction's context at every ask")
	}
}

// readCase is one read call of the faulted fixture: read runs it in r and
// reports whether it answered anything but its zero result (a callback
// call included) and whether it answered every part of the stored
// answer, which it does when nothing fails; asks is how many accesses it
// then makes.
type readCase struct {
	read func(f *fixture, r *bolttable.ReadTx) (answered, stored bool, err error)
	want bolttabletest.Read
	asks int
}

func readCases() []readCase {
	named := func(call, index string) bolttabletest.Read {
		return bolttabletest.Read{Call: call, Namespace: "app", Table: "users", Index: index}
	}
	file := func(call string) bolttabletest.Read { return bolttabletest.Read{Call: call} }
	return []readCase{
		{want: named("Table.Get", ""), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			v, found, err := f.users.Get(r, 1)
			return found || !reflect.DeepEqual(v, user{}), found && reflect.DeepEqual(v, seedRows[1]), err
		}},
		{want: named("Table.Scan", ""), asks: len(seedRows) + 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			n := 0
			err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
			return n > 0, n == len(seedRows), err
		}},
		{want: named("Table.Sequence", ""), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			n, err := f.users.Sequence(r)
			return n != 0, n == uint64(len(seedRows)), err
		}},
		{want: named("Index.Lookup", "by_email"), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			hit, found, err := f.byEmail.Lookup(r, []byte("a@x"))
			return found || hit.RowKey != 0 || hit.IndexKey != nil || hit.Proj != nil, found && hit.RowKey == 1, err
		}},
		{want: named("Index.Row", "by_email"), asks: 2, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			v, found, err := f.byEmail.Row(r, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return found || !reflect.DeepEqual(v, user{}), found && reflect.DeepEqual(v, seedRows[1]), err
		}},
		{want: named("Index.Scan", "by_tag"), asks: 4, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			n := 0
			err := f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return true, nil })
			return n > 0, n == 3, err
		}},
		{want: named("Counter.Total", "count"), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			n, err := f.count.Total(r)
			return n != 0, n == int64(len(seedRows)), err
		}},
		{want: named("ReadTx.TableGeneration", ""), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			g, err := r.TableGeneration(f.users)
			return g != bolttable.Generation{}, g != bolttable.Generation{}, err
		}},
		{want: file("ReadTx.Rev"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			rev, err := r.Rev()
			return rev != 0, rev != 0, err
		}},
		{want: file("ReadTx.Since"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			p, err := r.Since(0, 10)
			return p.Changes != nil || p.Full || p.More, len(p.Changes) == len(seedRows), err
		}},
		{want: file("ReadTx.StampHead"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			h, ok, err := r.StampHead()
			return ok || !h.IsZero(), ok && h.Equal(stampMS(stampBase)), err
		}},
		{want: file("ReadTx.Declarations"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, bool, error) {
			d, err := r.Declarations()
			return d != nil, len(d) > 0, err
		}},
	}
}

func TestFaultsReadFailsEachRead(t *testing.T) {
	for _, c := range readCases() {
		t.Run(c.want.Call+" asks", func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			rf.failing(failNth(c.want.Call, c.asks+1))
			view(t, f.db, func(r *bolttable.ReadTx) {
				if _, stored, err := c.read(f, r); err != nil || !stored {
					t.Fatalf("stored %v, %v; want the stored answer", stored, err)
				}
				wantAsks(t, rf, c.want, c.asks)
				wantContexts(t, rf.ctxs, r.Context())
			})
		})
		t.Run(c.want.Call+" in View", func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			rf.failing(failCall(c.want.Call))
			view(t, f.db, func(r *bolttable.ReadTx) {
				answered, _, err := c.read(f, r)
				wantReadFault(t, err)
				if answered {
					t.Error("the failed read answered a result")
				}
			})
			wantAsks(t, rf, c.want, 1)
		})
		t.Run(c.want.Call+" in Update", func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			rf.failing(failCall(c.want.Call))
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				answered, _, rerr := c.read(f, tx.Read())
				wantReadFault(t, rerr)
				if answered {
					t.Error("the failed read answered a result")
				}
				wantContexts(t, rf.ctxs, tx.Context())
				if tx.Err() != nil {
					t.Errorf("Err = %v after a read fault, want nil", tx.Err())
				}
				return f.users.Put(tx, 9, &user{Name: "after"})
			})
			if err != nil {
				t.Fatalf("Update = %v, want its write to commit", err)
			}
			rf.failing(nil)
			if _, found, err := getUser(t, f, 9); err != nil || !found {
				t.Errorf("Get 9 = %v, %v after the Update, want the row", found, err)
			}
		})
	}
}

func TestFaultsReadFailsALaterAccessOfOneRead(t *testing.T) {
	t.Run("Index.Row's row after its entry", func(t *testing.T) {
		rf := &readFaults{}
		f := faultedFixture(t, rf)
		rf.failing(failNth("Index.Row", 2))
		v, found, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
		wantReadFault(t, err)
		if found || !reflect.DeepEqual(v, user{}) {
			t.Error("the failed read answered the row")
		}
		wantAsks(t, rf, bolttabletest.Read{Call: "Index.Row", Namespace: "app", Table: "users", Index: "by_email"}, 2)
	})
	for _, c := range []struct {
		scan func(f *fixture, r *bolttable.ReadTx) (visited int, err error)
		call string
		fail int
	}{
		{call: "Table.Scan", fail: 2, scan: func(f *fixture, r *bolttable.ReadTx) (int, error) {
			n := 0
			err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
			return n, err
		}},
		{call: "Table.Scan", fail: len(seedRows) + 1, scan: func(f *fixture, r *bolttable.ReadTx) (int, error) {
			n := 0
			err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
			return n, err
		}},
		{call: "Index.Scan", fail: 4, scan: func(f *fixture, r *bolttable.ReadTx) (int, error) {
			n := 0
			err := f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return true, nil })
			return n, err
		}},
	} {
		t.Run(c.call+" step "+strconv.Itoa(c.fail), func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			rf.failing(failNth(c.call, c.fail))
			view(t, f.db, func(r *bolttable.ReadTx) {
				n, err := c.scan(f, r)
				wantReadFault(t, err)
				if n != c.fail-1 {
					t.Errorf("visited %d, want the %d before the failed step", n, c.fail-1)
				}
			})
		})
	}
	for _, step := range []int{2, len(seedRows) + 2} {
		t.Run("a drifted Counter.Total's row sum, ask "+strconv.Itoa(step), func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.SetDriftFlag(tx, f.count) }); err != nil {
				t.Fatal(err)
			}
			rf.failing(failNth("Counter.Total", step))
			n, err := totalErr(t, f.db, f.count)
			wantReadFault(t, err)
			if n != 0 {
				t.Errorf("total %d beside the fault, want 0", n)
			}
			wantAsks(t, rf, bolttabletest.Read{Call: "Counter.Total", Namespace: "app", Table: "users", Index: "count"}, step)
		})
	}
}

// TestFaultsReadAsksNoAccessBeyondTheRead fails the ask after the one
// access each read needs, so a further access shows as its error.
func TestFaultsReadAsksNoAccessBeyondTheRead(t *testing.T) {
	hit := bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1}
	rowAt := bolttabletest.Read{Call: "Index.Row", Namespace: "app", Table: "users", Index: "by_email"}
	row := func(f *fixture, r *bolttable.ReadTx) (int, error) {
		v, found, err := f.byEmail.Row(r, hit)
		if found || !reflect.DeepEqual(v, user{}) {
			return 1, err
		}
		return 0, err
	}
	for _, c := range []struct {
		move    func(f *fixture, tx *bolttable.Tx) error // nil leaves the seeded rows
		read    func(f *fixture, r *bolttable.ReadTx) (visited int, err error)
		name    string
		want    bolttabletest.Read
		visited int
	}{
		{
			name: "Index.Row of a hit whose entry is gone", want: rowAt, read: row,
			move: func(f *fixture, tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Email: "z@x", Name: "a"}) },
		},
		{
			name: "Index.Row of a hit whose entry names another row", want: rowAt, read: row,
			move: func(f *fixture, tx *bolttable.Tx) error {
				if err := f.users.Put(tx, 1, &user{Email: "z@x", Name: "a"}); err != nil {
					return err
				}
				return f.users.Put(tx, 2, &user{Email: "a@x", Name: "b"})
			},
		},
		{
			name: "Table.Scan its callback stops", want: bolttabletest.Read{Call: "Table.Scan", Namespace: "app", Table: "users"}, visited: 1,
			read: func(f *fixture, r *bolttable.ReadTx) (int, error) {
				n := 0
				err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return false, nil })
				return n, err
			},
		},
		{
			name: "Index.Scan its callback stops", want: bolttabletest.Read{Call: "Index.Scan", Namespace: "app", Table: "users", Index: "by_tag"}, visited: 1,
			read: func(f *fixture, r *bolttable.ReadTx) (int, error) {
				n := 0
				err := f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return false, nil })
				return n, err
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			if c.move != nil {
				if err := update(t, f.db, func(tx *bolttable.Tx) error { return c.move(f, tx) }); err != nil {
					t.Fatal(err)
				}
			}
			rf.failing(failNth(c.want.Call, 2))
			view(t, f.db, func(r *bolttable.ReadTx) {
				if n, err := c.read(f, r); err != nil || n != c.visited {
					t.Errorf("visited %d, %v; want %d, nil", n, err, c.visited)
				}
			})
			wantAsks(t, rf, c.want, 1)
		})
	}
}

func TestFaultsReadPanicReachesTheReader(t *testing.T) {
	type hookPanic struct{}
	f := fixtureWith(t, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{
		Read: func(context.Context, bolttabletest.Read) error { panic(hookPanic{}) },
	}))
	view(t, f.db, func(r *bolttable.ReadTx) {
		defer func() {
			if got := recover(); got != (hookPanic{}) {
				t.Errorf("recovered %v, want the hook's own panic", got)
			}
		}()
		_, _, err := f.users.Get(r, 1)
		t.Errorf("Get = %v, want the hook's panic", err)
	})
}

// TestFaultsReadFailsAStoredPendingReset fails PendingResets on a file
// that holds pending entries, so an entry answered beside the fault shows.
func TestFaultsReadFailsAStoredPendingReset(t *testing.T) {
	path, last := clearedTwice(t)
	rf := &readFaults{}
	db, err := bolttable.Open(t.Context(), path, last.schema(t), bolttabletest.WithFaults(bolttable.Options{Name: "app"}, bolttabletest.Faults{Read: rf.read}))
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	want := bolttabletest.Read{Call: "ReadTx.PendingResets"}
	faulted := func(r *bolttable.ReadTx) {
		t.Helper()
		e, err := r.PendingResets()
		wantReadFault(t, err)
		if e != nil {
			t.Errorf("entries %v beside the fault, want nil", e)
		}
		wantContexts(t, rf.ctxs, r.Context())
	}
	var stored []bolttable.JournalEntry
	rf.failing(failNth(want.Call, 2))
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if stored, err = r.PendingResets(); err != nil || len(stored) == 0 {
			t.Fatalf("%d entries, %v; want the pending ones", len(stored), err)
		}
	})
	wantAsks(t, rf, want, 1)
	rf.failing(failCall(want.Call))
	view(t, db, faulted)
	wantAsks(t, rf, want, 1)
	rf.failing(failCall(want.Call))
	if err := update(t, db, func(tx *bolttable.Tx) error {
		faulted(tx.Read())
		if tx.Err() != nil {
			t.Errorf("Err = %v after a read fault, want nil", tx.Err())
		}
		for _, e := range stored {
			if err := tx.AckClear(e.Namespace, e.Table, e.Generation); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Update = %v, want its acknowledgements to commit", err)
	}
	rf.failing(nil)
	if e := pendingOf(t, db); len(e) != 0 {
		t.Errorf("entries %v after the Update acknowledged them, want none", e)
	}
}

func TestFaultsReadSelectsOneOfATablesTwoLookups(t *testing.T) {
	rf := &readFaults{}
	rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Index == "by_name" })
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "shop", bolttable.NamespaceOptions{ID: "store"})
	tb, err := bolttable.DefineTable(ns, 'u', "users", bolttable.Uint64Key{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "store.users"})
	if err != nil {
		t.Fatal(err)
	}
	byEmail := defineIndex(t, tb, "by_email", true, emailEntries)
	byName := defineIndex(t, tb, "by_name", true, func(_ uint64, v *user) ([]bolttable.Entry, error) {
		return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
	})
	db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), s, faultedOptions(rf), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 1, &user{Email: "a@x", Name: "a"}) }); err != nil {
		t.Fatal(err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if _, found, err := byEmail.Lookup(r, []byte("a@x")); err != nil || !found {
			t.Errorf("by_email = %v, %v, want the row", found, err)
		}
		_, found, err := byName.Lookup(r, []byte("a"))
		wantReadFault(t, err)
		if found {
			t.Error("the failed lookup found the row")
		}
	})
	want := []bolttabletest.Read{
		{Call: "Index.Lookup", Namespace: "shop", Table: "users", Index: "by_email"},
		{Call: "Index.Lookup", Namespace: "shop", Table: "users", Index: "by_name"},
	}
	if !slices.Equal(rf.asked, want) {
		t.Errorf("asks %+v, want %+v", rf.asked, want)
	}
}

func TestFaultsReadIsNeverAskedByWritesOrTheLibrary(t *testing.T) {
	rf := &readFaults{}
	rf.failing(func(bolttabletest.Read, int) bool { return true })
	path := filepath.Join(t.TempDir(), "x.db")
	created := fixtureSchemaInto(t, &fixture{})
	db, err := bolttable.Create(t.Context(), path, created.schema, faultedOptions(rf), func(tx *bolttable.Tx) error {
		if err := created.users.Put(tx, 1, &user{Email: "a@x", Name: "a"}); err != nil {
			return err
		}
		_, _, err := created.users.Get(tx.Read(), 1)
		return err
	})
	if err != nil {
		t.Fatalf("Create = %v, want its init's read to pass", err)
	}
	closeAtEnd(t, db)
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if _, err := created.users.Delete(tx, 1); err != nil {
			return err
		}
		return created.users.Put(tx, 2, &user{Email: "z@x", Name: "z"})
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Report(t.Context()); err != nil {
		t.Errorf("Report = %v, want nil", err)
	}
	if len(rf.asked) != 0 {
		t.Fatalf("asks %+v by Create's init, writes and Report, want none", rf.asked)
	}
	err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, _, err := created.users.Get(r, 2)
		return err
	})
	wantReadFault(t, err)
	closeDB(t, db)
	rf = &readFaults{}
	rf.failing(func(bolttabletest.Read, int) bool { return true })
	opened := fixtureSchemaInto(t, &fixture{})
	l := newLive(t, path, opened.schema, faultedOptions(rf))
	var reports int
	if err := l.OnOpen(func(context.Context, *bolttable.DB, bolttable.Report) error { reports++; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := l.Open(t.Context()); err != nil {
		t.Fatalf("Open = %v, want the report its hook gets to pass", err)
	}
	if reports != 1 || len(rf.asked) != 0 {
		t.Fatalf("%d hook runs, asks %+v by the open and its report, want 1 run and none", reports, rf.asked)
	}
	err = l.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, _, err := opened.users.Get(r, 2)
		return err
	})
	wantReadFault(t, err)
	rf.failing(func(bolttabletest.Read, int) bool { return true })
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatalf("Reopen = %v, want the report its hook gets to pass", err)
	}
	if reports != 2 || len(rf.asked) != 0 {
		t.Fatalf("%d hook runs, asks %+v by the reopen and its report, want 2 runs and none", reports, rf.asked)
	}
	err = l.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, _, err := opened.users.Get(r, 2)
		return err
	})
	wantReadFault(t, err)
}

func TestFaultsReadFailsAReadInBeforeCommit(t *testing.T) {
	rf := &readFaults{}
	var f *fixture
	var got user
	var found bool
	var readErr error
	o := faultedOptions(rf)
	o.BeforeCommit = func(tx *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		got, found, readErr = f.users.Get(tx.Read(), 9)
		return p.Touched, nil
	}
	f = fixtureWith(t, o)
	rf.failing(failCall("Table.Get"))
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 9, &user{Name: "after"}) }); err != nil {
		t.Fatalf("Update = %v, want its write to commit", err)
	}
	wantReadFault(t, readErr)
	if found || !reflect.DeepEqual(got, user{}) {
		t.Error("the failed read answered the row its run wrote")
	}
	wantAsks(t, rf, bolttabletest.Read{Call: "Table.Get", Namespace: "app", Table: "users"}, 1)
	rf.failing(nil)
	if _, found, err := getUser(t, f, 9); err != nil || !found {
		t.Errorf("Get 9 = %v, %v after the Update, want the row", found, err)
	}
}

func TestFaultsReadFailsABatchMemberAlone(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	rf := &readFaults{}
	f := faultedFixture(t, rf)
	rf.failing(failCall("Table.Get"))
	var runs []context.Context
	got := joinInOrder(t, f.db, nil,
		func(tx *bolttable.Tx) error {
			runs = append(runs, tx.Context())
			_, _, err := f.users.Get(tx.Read(), 1)
			return err
		},
		func(tx *bolttable.Tx) error { return f.users.Put(tx, 9, &user{Name: "sibling"}) })
	wantReadFault(t, await(t, got[0], "the reading member"))
	if err := await(t, got[1], "the writing member"); err != nil {
		t.Errorf("the sibling = %v, want its write to commit", err)
	}
	if len(runs) != 2 || !slices.Equal(rf.ctxs, runs) {
		t.Errorf("%d runs, the hook's contexts match them: %v; want its group run, then its run alone", len(runs), slices.Equal(rf.ctxs, runs))
	}
	rf.failing(nil)
	if _, found, err := getUser(t, f, 9); err != nil || !found {
		t.Errorf("Get 9 = %v, %v, want the sibling's row", found, err)
	}
}

func TestWithReadFaultFailsAReadOnlyOpensRead(t *testing.T) {
	f := seeded(t)
	closeDB(t, f.db)
	rf := &readFaults{}
	rf.failing(failCall("Table.Get"))
	base := bolttable.ReadOptions{Logger: slog.New(slog.DiscardHandler)}
	o := bolttabletest.WithReadFault(base, rf.read)
	cleared := bolttabletest.WithReadFault(o, nil)
	if o == base || o.Logger != base.Logger || cleared != base {
		t.Fatal("WithReadFault does not set the hook alone, or a nil hook does not clear it alone")
	}
	readOnly := func(o bolttable.ReadOptions, fn func(r *bolttable.ReadTx)) {
		t.Helper()
		db, err := bolttable.OpenReadOnly(t.Context(), f.path, fixtureSchemaInto(t, f).schema, o)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := db.Close(closeContext(t)); err != nil {
				t.Error(err)
			}
		}()
		if err := db.View(t.Context(), func(r *bolttable.ReadTx) error { fn(r); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	readOnly(o, func(r *bolttable.ReadTx) {
		v, found, err := f.users.Get(r, 1)
		wantReadFault(t, err)
		if found || !reflect.DeepEqual(v, user{}) {
			t.Error("the failed read answered a row")
		}
		wantContexts(t, rf.ctxs, r.Context())
	})
	wantAsks(t, rf, bolttabletest.Read{Call: "Table.Get", Namespace: "app", Table: "users"}, 1)
	rf.failing(failCall("Table.Get"))
	readOnly(cleared, func(r *bolttable.ReadTx) {
		if _, found, err := f.users.Get(r, 1); err != nil || !found {
			t.Errorf("Get 1 = %v, %v under the cleared hook, want the row", found, err)
		}
	})
	if len(rf.asked) != 0 {
		t.Errorf("asks %+v under the cleared hook, want none", rf.asked)
	}
}

func TestFaultsReadFailsBlobHeaderReads(t *testing.T) {
	k, k2 := oneByteHeader("k", "p"), oneByteHeader("k2", "q")
	scanAll := blobHeaderRead{call: "ScanBlobHeaders", run: scanBlobHeaders(true)}
	getK2 := blobHeaderRead{call: "GetBlobHeader", found: true, run: getBlobHeader("k2")}
	for _, c := range []struct {
		read     blobHeaderRead
		back     blobHeaderRead // reads the Update's row back
		backSeen []seenHeader
		name     string
		asks     int // when nothing fails, on the one-row fixture
		fail     int // the failing ask, from 1
		backAsks int
	}{
		{
			name: "GetBlobHeader", asks: 1, fail: 1, read: blobHeaderRead{call: "GetBlobHeader", found: true, run: getBlobHeader("k")},
			back: getK2, backAsks: 1, backSeen: []seenHeader{k2},
		},
		{name: "ScanBlobHeaders step 1", asks: 2, fail: 1, read: scanAll, back: scanAll, backAsks: 3, backSeen: []seenHeader{k, k2}},
		{name: "ScanBlobHeaders step 2", asks: 2, fail: 2, read: scanAll, back: scanAll, backAsks: 3, backSeen: []seenHeader{k, k2}},
		{
			name: "ScanBlobHeaders its callback stops", asks: 1, fail: 1, read: blobHeaderRead{call: "ScanBlobHeaders", run: scanBlobHeaders(false)},
			back: scanAll, backAsks: 3, backSeen: []seenHeader{k, k2},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			rf := &readFaults{}
			f := newBlobFixture(t, faultedOptions(rf), 0)
			f.put(t, []byte("k"), bolttable.Blob{Base: blobBase, Data: []byte("p")})
			phase := func(t *testing.T, r *bolttable.ReadTx, read blobHeaderRead, fails bool, asks int, want []seenHeader) {
				t.Helper()
				found, seen, err := read.run(f, r)
				if fails {
					wantReadFault(t, err)
				} else if err != nil {
					t.Errorf("err = %v, want nil", err)
				}
				if found != (read.found && !fails) || !slices.EqualFunc(seen, want, seenHeader.equal) {
					t.Errorf("found %v, headers %+v; want %v, %+v", found, seen, read.found && !fails, want)
				}
				wantAsks(t, rf, bolttabletest.Read{Call: read.call, Namespace: "app", Table: "blobs"}, asks)
				wantContexts(t, rf.ctxs, r.Context())
			}
			before := []seenHeader{k}[:c.fail-1]
			rf.failing(failNth(c.read.call, c.asks+1))
			view(t, f.db, func(r *bolttable.ReadTx) { phase(t, r, c.read, false, c.asks, []seenHeader{k}) })
			rf.failing(failNth(c.read.call, c.fail))
			view(t, f.db, func(r *bolttable.ReadTx) { phase(t, r, c.read, true, c.fail, before) })
			rf.failing(failNth(c.read.call, c.fail))
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				phase(t, tx.Read(), c.read, true, c.fail, before)
				if tx.Err() != nil {
					t.Errorf("Err = %v after a read fault, want nil", tx.Err())
				}
				return f.blobs.Put(tx, []byte("k2"), &bolttable.Blob{Base: blobBase, Data: []byte("q")})
			}); err != nil {
				t.Fatalf("Update = %v, want its write to commit", err)
			}
			rf.failing(failNth(c.back.call, c.backAsks+1))
			view(t, f.db, func(r *bolttable.ReadTx) { phase(t, r, c.back, false, c.backAsks, c.backSeen) })
		})
	}
}

type blobHeaderRead struct {
	run   func(f *blobFixture, r *bolttable.ReadTx) (found bool, seen []seenHeader, err error)
	call  string
	found bool // what run answers when nothing fails
}

type seenHeader struct {
	key string
	h   bolttable.BlobHeader
}

func oneByteHeader(key, data string) seenHeader {
	return seenHeader{key: key, h: bolttable.BlobHeader{Base: blobBase, Size: 1, SHA256: sha256.Sum256([]byte(data))}}
}

func (a seenHeader) equal(b seenHeader) bool {
	return a.key == b.key && a.h.Size == b.h.Size && a.h.Base.Equal(b.h.Base) && a.h.SHA256 == b.h.SHA256
}

func getBlobHeader(key string) func(f *blobFixture, r *bolttable.ReadTx) (bool, []seenHeader, error) {
	return func(f *blobFixture, r *bolttable.ReadTx) (bool, []seenHeader, error) {
		h, found, err := bolttable.GetBlobHeader(f.blobs, r, []byte(key))
		if !found && h == (bolttable.BlobHeader{}) {
			return false, nil, err
		}
		return found, []seenHeader{{key: key, h: h}}, err
	}
}

func scanBlobHeaders(more bool) func(f *blobFixture, r *bolttable.ReadTx) (bool, []seenHeader, error) {
	return func(f *blobFixture, r *bolttable.ReadTx) (bool, []seenHeader, error) {
		var seen []seenHeader
		err := bolttable.ScanBlobHeaders(f.blobs, r, bolttable.Range{}, func(k []byte, h bolttable.BlobHeader) (bool, error) {
			seen = append(seen, seenHeader{key: string(k), h: h})
			return more, nil
		})
		return false, seen, err
	}
}
