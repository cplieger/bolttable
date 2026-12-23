package bolttable_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

var errInjectedRead = errors.New("injected read fault")

// readFaults is a Faults.Read that records every ask and fails the asks
// its fail function selects; fail gets each ask's ordinal among the asks
// of its Call, from 1.
type readFaults struct {
	fail  func(r bolttabletest.Read, n int) bool
	asked []bolttabletest.Read
	mu    sync.Mutex
}

func (rf *readFaults) read(_ context.Context, r bolttabletest.Read) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.asked = append(rf.asked, r)
	if rf.fail != nil && rf.fail(r, len(rf.of(r.Call))) {
		return errInjectedRead
	}
	return nil
}

// failing sets fail; nil fails nothing.
func (rf *readFaults) failing(fail func(r bolttabletest.Read, n int) bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.fail = fail
}

// of answers the asks of call so far; the caller holds mu or no read runs.
func (rf *readFaults) of(call string) []bolttabletest.Read {
	var out []bolttabletest.Read
	for _, r := range rf.asked {
		if r.Call == call {
			out = append(out, r)
		}
	}
	return out
}

// faultedFixture is a seeded fixture whose reads ask rf.
func faultedFixture(t *testing.T, rf *readFaults) *fixture {
	t.Helper()
	f := fixtureWith(t, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Read: rf.read}))
	for k, v := range seedRows {
		mustPut(t, f, k, v)
	}
	return f
}

// wantReadFault fails the test unless err is the injected read fault.
func wantReadFault(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrReadFault) || !errors.Is(err, errInjectedRead) {
		t.Errorf("err = %v, want ErrReadFault wrapping the injected error", err)
	}
}

// readCase is one read call of the fixture: read runs it in r and reports
// whether it answered anything but its zero result.
type readCase struct {
	read func(f *fixture, r *bolttable.ReadTx) (answered bool, err error)
	want bolttabletest.Read
}

func readCases() []readCase {
	users := bolttabletest.Read{Namespace: "app", Table: "users"}
	named := func(call, index string) bolttabletest.Read {
		r := users
		r.Call, r.Index = call, index
		return r
	}
	file := func(call string) bolttabletest.Read { return bolttabletest.Read{Call: call} }
	return []readCase{
		{want: named("Table.Get", ""), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			v, found, err := f.users.Get(r, 1)
			return found || v.Name != "", err
		}},
		{want: named("Table.Scan", ""), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n := 0
			err := f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
			return n > 0, err
		}},
		{want: named("Table.Sequence", ""), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n, err := f.users.Sequence(r)
			return n != 0, err
		}},
		{want: named("Index.Lookup", "by_email"), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			_, found, err := f.byEmail.Lookup(r, []byte("a@x"))
			return found, err
		}},
		{want: named("Index.Row", "by_email"), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			_, found, err := f.byEmail.Row(r, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
			return found, err
		}},
		{want: named("Index.Scan", "by_tag"), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n := 0
			err := f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return true, nil })
			return n > 0, err
		}},
		{want: named("Counter.Total", "count"), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			n, err := f.count.Total(r)
			return n != 0, err
		}},
		{want: named("ReadTx.TableGeneration", ""), read: func(f *fixture, r *bolttable.ReadTx) (bool, error) {
			g, err := r.TableGeneration(f.users)
			return g != bolttable.Generation{}, err
		}},
		{want: file("ReadTx.Rev"), read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			rev, err := r.Rev()
			return rev != 0, err
		}},
		{want: file("ReadTx.Since"), read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			p, err := r.Since(0, 10)
			return len(p.Changes) > 0 || p.Full, err
		}},
		{want: file("ReadTx.PendingResets"), read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			e, err := r.PendingResets()
			return e != nil, err
		}},
		{want: file("ReadTx.StampHead"), read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			_, ok, err := r.StampHead()
			return ok, err
		}},
		{want: file("ReadTx.Declarations"), read: func(_ *fixture, r *bolttable.ReadTx) (bool, error) {
			d, err := r.Declarations()
			return d != nil, err
		}},
	}
}

func TestFaultsReadFailsEachRead(t *testing.T) {
	for _, c := range readCases() {
		t.Run(c.want.Call+" in View", func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Call == c.want.Call })
			view(t, f.db, func(r *bolttable.ReadTx) {
				answered, err := c.read(f, r)
				wantReadFault(t, err)
				if answered {
					t.Error("the failed read answered a result")
				}
			})
			if got := rf.of(c.want.Call); len(got) == 0 || got[0] != c.want {
				t.Errorf("asks %+v, want the first to be %+v", got, c.want)
			}
		})
		t.Run(c.want.Call+" in Update", func(t *testing.T) {
			rf := &readFaults{}
			f := faultedFixture(t, rf)
			rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Call == c.want.Call })
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				_, rerr := c.read(f, tx.Read())
				wantReadFault(t, rerr)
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
	second := func(call string) func(bolttabletest.Read, int) bool {
		return func(r bolttabletest.Read, n int) bool { return r.Call == call && n == 2 }
	}
	t.Run("Index.Row's row after its entry", func(t *testing.T) {
		rf := &readFaults{}
		f := faultedFixture(t, rf)
		rf.failing(second("Index.Row"))
		_, found, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte("a@x"), RowKey: 1})
		wantReadFault(t, err)
		if found || len(rf.of("Index.Row")) != 2 {
			t.Errorf("found %v after %d asks, want not found after 2", found, len(rf.of("Index.Row")))
		}
	})
	t.Run("a Scan's second step", func(t *testing.T) {
		rf := &readFaults{}
		f := faultedFixture(t, rf)
		rf.failing(second("Table.Scan"))
		keys, err := scanUsers(t, f, bolttable.Range{})
		wantReadFault(t, err)
		if len(keys) != 1 {
			t.Errorf("visited %v, want exactly the first row", keys)
		}
	})
	t.Run("a drifted Counter.Total's row sum", func(t *testing.T) {
		rf := &readFaults{}
		f := faultedFixture(t, rf)
		if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.SetDriftFlag(tx, f.count) }); err != nil {
			t.Fatal(err)
		}
		rf.failing(second("Counter.Total"))
		_, err := totalErr(t, f.db, f.count)
		wantReadFault(t, err)
		if got := rf.of("Counter.Total"); len(got) != 2 || got[1].Index != "count" {
			t.Errorf("asks %+v, want the stored total's, then the sum's first step naming count", got)
		}
	})
}

func TestFaultsReadSelectsOneOfATablesReads(t *testing.T) {
	rf := &readFaults{}
	f := faultedFixture(t, rf)
	rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Index == "tags" })
	view(t, f.db, func(r *bolttable.ReadTx) {
		if n, err := f.count.Total(r); err != nil || n != int64(len(seedRows)) {
			t.Errorf("count = %d, %v, want %d", n, err, len(seedRows))
		}
		_, err := f.tags.Total(r)
		wantReadFault(t, err)
	})
}

func TestFaultsReadIsNeverAskedByWritesOrTheLibrary(t *testing.T) {
	rf := &readFaults{}
	rf.failing(func(bolttabletest.Read, int) bool { return true })
	f := faultedFixture(t, rf)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		if _, err := f.users.Delete(tx, 3); err != nil {
			return err
		}
		return f.users.Put(tx, 1, &user{Email: "z@x", Name: "z"})
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Report(t.Context()); err != nil {
		t.Errorf("Report = %v, want nil", err)
	}
	if len(rf.asked) != 0 {
		t.Errorf("asked %+v by writes and the report, want none", rf.asked)
	}
}

func TestFaultsReadFailsABatchMemberAlone(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	rf := &readFaults{}
	f := faultedFixture(t, rf)
	rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Call == "Table.Get" })
	got := joinInOrder(t, f.db, nil,
		func(tx *bolttable.Tx) error {
			_, _, err := f.users.Get(tx.Read(), 1)
			return err
		},
		func(tx *bolttable.Tx) error { return f.users.Put(tx, 9, &user{Name: "sibling"}) })
	wantReadFault(t, await(t, got[0], "the reading member"))
	if err := await(t, got[1], "the writing member"); err != nil {
		t.Errorf("the sibling = %v, want its write to commit", err)
	}
	if n := len(rf.of("Table.Get")); n != 2 {
		t.Errorf("Get asked %d times, want 2: its group run, then its run alone", n)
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
	rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Call == "Table.Get" })
	o := bolttabletest.WithReadFault(bolttable.ReadOptions{}, rf.read)
	if o == (bolttable.ReadOptions{}) {
		t.Fatal("WithReadFault set nothing")
	}
	db, err := bolttable.OpenReadOnly(t.Context(), f.path, fixtureSchemaInto(t, f).schema, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(closeContext(t)) })
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, found, err := f.users.Get(r, 1)
		wantReadFault(t, err)
		if found {
			t.Error("the failed read found a row")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(rf.asked) != 1 {
		t.Errorf("asked %+v, want only the Get: the open's own reads never ask", rf.asked)
	}
}

func TestFaultsReadFailsBlobHeaderReads(t *testing.T) {
	rf := &readFaults{}
	f := newBlobFixture(t, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Read: rf.read}), 0)
	f.put(t, []byte("k"), bolttable.Blob{Base: blobBase, Data: []byte("p")})
	want := bolttabletest.Read{Namespace: "app", Table: "blobs"}
	for _, c := range []struct {
		read func(r *bolttable.ReadTx) error
		call string
	}{
		{call: "GetBlobHeader", read: func(r *bolttable.ReadTx) error {
			_, _, err := bolttable.GetBlobHeader(f.blobs, r, []byte("k"))
			return err
		}},
		{call: "ScanBlobHeaders", read: func(r *bolttable.ReadTx) error {
			return bolttable.ScanBlobHeaders(f.blobs, r, bolttable.Range{}, func([]byte, bolttable.BlobHeader) (bool, error) { return true, nil })
		}},
	} {
		t.Run(c.call, func(t *testing.T) {
			rf.failing(func(r bolttabletest.Read, _ int) bool { return r.Call == c.call })
			view(t, f.db, func(r *bolttable.ReadTx) { wantReadFault(t, c.read(r)) })
			want.Call = c.call
			if got := rf.of(c.call); len(got) != 1 || got[0] != want {
				t.Errorf("asks %+v, want one %+v", got, want)
			}
		})
	}
}
