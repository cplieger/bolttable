package bolttable_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

var errInjectedRead = errors.New("injected read fault")

// readFaults is a Faults.Read that records every ask with its context and
// fails the asks fail selects; fail gets each ask's ordinal among the
// asks of its Call, from 1.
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

func (rf *readFaults) failing(fail func(r bolttabletest.Read, n int) bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.fail = fail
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

// readCase is one read call of the seeded fixture: read runs it in r and
// reports whether it answered anything but its zero result (a callback
// call included); asks is how many accesses it makes when nothing fails.
type readCase struct {
	read func(f *fixture, r *bolttable.ReadTx) (answered bool, err error)
	want bolttabletest.Read
	asks int
}

func readCases() []readCase {
	named := func(call, index string) bolttabletest.Read {
		return bolttabletest.Read{Call: call, Namespace: "app", Table: "users", Index: index}
	}
	file := func(call string) bolttabletest.Read { return bolttabletest.Read{Call: call} }
	return []readCase{
		{want: named("Table.Get", ""), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			v, found, err := f.users.Get(r, 1)
			return found || !reflect.DeepEqual(v, user{}), err
		}},
		{want: named("Table.Scan", ""), asks: len(seedRows) + 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n := 0
			err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
			return n > 0, err
		}},
		{want: named("Table.Sequence", ""), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n, err := f.users.Sequence(r)
			return n != 0, err
		}},
		{want: named("Index.Lookup", "by_email"), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			hit, found, err := f.byEmail.Lookup(r, []byte("a@x"))
			return found || hit.RowKey != 0 || hit.IndexKey != nil || hit.Proj != nil, err
		}},
		{want: named("Index.Row", "by_email"), asks: 2, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			v, found, err := f.byEmail.Row(r, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return found || !reflect.DeepEqual(v, user{}), err
		}},
		{want: named("Index.Scan", "by_tag"), asks: 4, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n := 0
			err := f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return true, nil })
			return n > 0, err
		}},
		{want: named("Counter.Total", "count"), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n, err := f.count.Total(r)
			return n != 0, err
		}},
		{want: named("ReadTx.TableGeneration", ""), asks: 1, read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			g, err := r.TableGeneration(f.users)
			return g != bolttable.Generation{}, err
		}},
		{want: file("ReadTx.Rev"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			rev, err := r.Rev()
			return rev != 0, err
		}},
		{want: file("ReadTx.Since"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			p, err := r.Since(0, 10)
			return p.Changes != nil || p.Full || p.More, err
		}},
		{want: file("ReadTx.PendingResets"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			e, err := r.PendingResets()
			return e != nil, err
		}},
		{want: file("ReadTx.StampHead"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			h, ok, err := r.StampHead()
			return ok || !h.IsZero(), err
		}},
		{want: file("ReadTx.Declarations"), asks: 1, read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			d, err := r.Declarations()
			return d != nil, err
		}},
	}
}

func TestFaultsReadFailsEachRead(t *testing.T) {
	for _, c := range readCases() {
		t.Run(c.want.Call+" asks", func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			view(t, f.db, func(r *bolttable.ReadTx) {
				if _, err := c.read(f, r); err != nil {
					t.Fatal(err)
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
				answered, err := c.read(f, r)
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
				answered, rerr := c.read(f, tx.Read())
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
		t.Run(c.call+" step "+string(rune('0'+c.fail)), func(t *testing.T) {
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
		t.Run("a drifted Counter.Total's row sum, ask "+string(rune('0'+step)), func(t *testing.T) {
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
	o := bolttabletest.WithReadFault(bolttable.ReadOptions{}, rf.read)
	if o == (bolttable.ReadOptions{}) || bolttabletest.WithReadFault(o, nil) != (bolttable.ReadOptions{}) {
		t.Fatal("WithReadFault does not set the hook, or a nil hook does not clear it")
	}
	db, err := bolttable.OpenReadOnly(t.Context(), f.path, fixtureSchemaInto(t, f).schema, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(closeContext(t)) })
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, found, err := f.users.Get(r, 1)
		wantReadFault(t, err)
		if found || !reflect.DeepEqual(v, user{}) {
			t.Error("the failed read answered a row")
		}
		wantContexts(t, rf.ctxs, r.Context())
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	wantAsks(t, rf, bolttabletest.Read{Call: "Table.Get", Namespace: "app", Table: "users"}, 1)
}

func TestFaultsReadFailsBlobHeaderReads(t *testing.T) {
	header := bolttable.BlobHeader{Base: blobBase, Size: 1, SHA256: sha256.Sum256([]byte("p"))}
	stored := []seenHeader{{key: "k", h: header}}
	for _, c := range []struct {
		read  func(f *blobFixture, r *bolttable.ReadTx, key string) (found bool, seen []seenHeader, err error)
		call  string
		asks  int  // when nothing fails, on the one-row fixture
		fail  int  // the phase's failing ask, from 1
		found bool // what the read answers when nothing fails
	}{
		{call: "GetBlobHeader", asks: 1, fail: 1, found: true, read: getBlobHeader},
		{call: "ScanBlobHeaders", asks: 2, fail: 1, read: scanBlobHeaders},
		{call: "ScanBlobHeaders", asks: 2, fail: 2, read: scanBlobHeaders},
	} {
		t.Run(c.call+" step "+string(rune('0'+c.fail)), func(t *testing.T) {
			rf := &readFaults{}
			f := newBlobFixture(t, faultedOptions(rf), 0)
			f.put(t, []byte("k"), bolttable.Blob{Base: blobBase, Data: []byte("p")})
			want := bolttabletest.Read{Call: c.call, Namespace: "app", Table: "blobs"}
			phase := func(t *testing.T, r *bolttable.ReadTx, key string, fails bool, asks int, wantFound bool, wantSeen []seenHeader) {
				t.Helper()
				from := len(rf.asked)
				found, seen, err := c.read(f, r, key)
				if fails {
					wantReadFault(t, err)
				} else if err != nil {
					t.Errorf("err = %v, want nil", err)
				}
				if found != wantFound || !slices.EqualFunc(seen, wantSeen, seenHeader.equal) {
					t.Errorf("found %v, headers %+v, want %v, %+v", found, seen, wantFound, wantSeen)
				}
				if got := rf.asked[from:]; len(got) != asks || slices.ContainsFunc(got, func(a bolttabletest.Read) bool { return a != want }) {
					t.Errorf("asks %+v, want %d of %+v", got, asks, want)
				}
				wantContexts(t, rf.ctxs[from:], r.Context())
			}
			view(t, f.db, func(r *bolttable.ReadTx) { phase(t, r, "k", false, c.asks, c.found, stored) })
			rf.failing(func(r bolttabletest.Read, n int) bool { return r.Call == c.call && n == c.asks+c.fail })
			view(t, f.db, func(r *bolttable.ReadTx) { phase(t, r, "k", true, c.fail, false, stored[:c.fail-1]) })
			rf.failing(func(r bolttabletest.Read, n int) bool { return r.Call == c.call && n == c.asks+2*c.fail })
			if err := update(t, f.db, func(tx *bolttable.Tx) error {
				phase(t, tx.Read(), "k", true, c.fail, false, stored[:c.fail-1])
				if tx.Err() != nil {
					t.Errorf("Err = %v after a read fault, want nil", tx.Err())
				}
				return f.blobs.Put(tx, []byte("k2"), &bolttable.Blob{Base: blobBase, Data: []byte("q")})
			}); err != nil {
				t.Fatalf("Update = %v, want its write to commit", err)
			}
			rf.failing(nil)
			view(t, f.db, func(r *bolttable.ReadTx) {
				second := seenHeader{key: "k2", h: bolttable.BlobHeader{Base: blobBase, Size: 1, SHA256: sha256.Sum256([]byte("q"))}}
				if c.found {
					phase(t, r, "k2", false, 1, true, []seenHeader{second})
				} else {
					phase(t, r, "", false, 3, false, append(stored, second))
				}
			})
		})
	}
}

type seenHeader struct {
	key string
	h   bolttable.BlobHeader
}

func (a seenHeader) equal(b seenHeader) bool {
	return a.key == b.key && a.h.Size == b.h.Size && a.h.Base.Equal(b.h.Base) && a.h.SHA256 == b.h.SHA256
}

func getBlobHeader(f *blobFixture, r *bolttable.ReadTx, key string) (bool, []seenHeader, error) {
	h, found, err := bolttable.GetBlobHeader(f.blobs, r, []byte(key))
	if !found && h == (bolttable.BlobHeader{}) {
		return false, nil, err
	}
	return found, []seenHeader{{key: key, h: h}}, err
}

func scanBlobHeaders(f *blobFixture, r *bolttable.ReadTx, _ string) (bool, []seenHeader, error) {
	var seen []seenHeader
	err := bolttable.ScanBlobHeaders(f.blobs, r, bolttable.Range{}, func(k []byte, h bolttable.BlobHeader) (bool, error) {
		seen = append(seen, seenHeader{key: string(k), h: h})
		return true, nil
	})
	return false, seen, err
}
