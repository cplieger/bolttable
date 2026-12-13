package bolttable_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// within runs fn and fails the test when it has not returned in 5 s, the
// sign of a call that waits for the transaction it runs in.
func returnsWithin(t *testing.T, name string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return within 5 s", name)
	}
}

// wantReentrant fails unless err matches ErrReentrant with a message
// naming the refused call.
func wantReentrant(t *testing.T, err error, call string) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrReentrant) || !strings.Contains(err.Error(), call) {
		t.Errorf("%s = %v, want ErrReentrant naming %s", call, err, call)
	}
}

func viewNothing(*bolttable.ReadTx) error { return nil }

func TestNestedTxRefused(t *testing.T) {
	f := newFixture(t)
	putInner := func(tx *bolttable.Tx) error { return f.users.Put(tx, 90, &user{Name: "inner"}) }
	outerWrites := func(name string, w write) {
		t.Run("View inside "+name, func(t *testing.T) {
			returnsWithin(t, "the nested View", func() {
				if err := w(t.Context(), f.db, func(tx *bolttable.Tx) error {
					err := f.db.View(tx.Context(), viewNothing)
					wantReentrant(t, err, "View")
					if err != nil && !strings.Contains(err.Error(), "use tx.Read()") {
						t.Errorf("View inside a write = %v, want the text to point at tx.Read()", err)
					}
					wantReentrant(t, f.db.View(tx.Read().Context(), viewNothing), "View")
					return f.users.Put(tx, 1, &user{Name: "outer " + name})
				}); err != nil {
					t.Errorf("the outer %s = %v, want it to commit", name, err)
				}
			})
		})
		t.Run(name+" inside "+name, func(t *testing.T) {
			returnsWithin(t, "the nested write", func() {
				if err := w(t.Context(), f.db, func(tx *bolttable.Tx) error {
					wantReentrant(t, f.db.Update(tx.Context(), putInner), "Update")
					wantReentrant(t, f.db.Batch(tx.Context(), putInner), "Batch")
					return f.users.Put(tx, 2, &user{Name: "outer " + name})
				}); err != nil {
					t.Errorf("the outer %s = %v, want it to commit", name, err)
				}
			})
		})
	}
	for _, w := range writers {
		outerWrites(w.name, w.w)
	}
	t.Run("inside View", func(t *testing.T) {
		returnsWithin(t, "the nested calls", func() {
			if err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
				wantReentrant(t, f.db.Update(r.Context(), putInner), "Update")
				wantReentrant(t, f.db.Batch(r.Context(), putInner), "Batch")
				wantReentrant(t, f.db.View(r.Context(), viewNothing), "View")
				_, err := r.Declarations()
				return err
			}); err != nil {
				t.Errorf("the outer View = %v, want it to stay usable", err)
			}
		})
	})
	t.Run("a context derived from a marked one", func(t *testing.T) {
		returnsWithin(t, "the nested View", func() {
			_ = f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(tx.Context()), time.Minute)
				defer cancel()
				wantReentrant(t, f.db.View(ctx, viewNothing), "View")
				return nil
			})
		})
	})
	t.Run("a delivery's context of an earlier open of a Live", func(t *testing.T) {
		l, users := openLive(t, storeOptions())
		kept := make(chan context.Context, 1)
		if err := l.Update(t.Context(), afterCommit(users, 1, func(ctx context.Context) { kept <- ctx })); err != nil {
			t.Fatal(err)
		}
		ctx := <-kept
		if err := l.Reopen(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		db, release, err := l.Pin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		returnsWithin(t, "the writes from the kept context", func() {
			viaLive := l.Update(ctx, putRow(users, 2, 2))
			direct := db.Update(ctx, putRow(users, 2, 2))
			for _, err := range []error{viaLive, direct} {
				wantReentrant(t, err, "Update")
				if err != nil && !strings.Contains(err.Error(), "of the same handle") {
					t.Errorf("Update from an earlier open's delivery = %v, want the text to name the same handle", err)
				}
			}
			if viaLive == nil || direct == nil || viaLive.Error() != direct.Error() {
				t.Errorf("Live.Update = %v, the new open's DB.Update = %v, want one answer", viaLive, direct)
			}
		})
	})
	t.Run("the texts name the handle", func(t *testing.T) {
		_ = f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
			for _, err := range []error{f.db.View(tx.Context(), viewNothing), f.db.Update(tx.Context(), putInner)} {
				if err == nil || !strings.Contains(err.Error(), "inside a transaction of the same handle") {
					t.Errorf("a nested call = %v, want the text to name a transaction of the same handle", err)
				}
			}
			return nil
		})
	})
	view(t, f.db, func(r *bolttable.ReadTx) {
		for _, k := range []uint64{1, 2} {
			if _, ok := bolttable.StoredRow(r, f.users, u64(k)); !ok {
				t.Errorf("the outer write of row %d did not commit", k)
			}
		}
		if _, ok := bolttable.StoredRow(r, f.users, u64(90)); ok {
			t.Error("a refused inner write committed")
		}
	})
	path := f.path
	closeDB(t, f.db)
	ro, err := bolttable.OpenReadOnly(t.Context(), path, readSchema(t), bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ro.Close(closeContext(t)) }()
	returnsWithin(t, "a View inside a read-only View", func() {
		if err := ro.View(t.Context(), func(r *bolttable.ReadTx) error {
			wantReentrant(t, ro.View(r.Context(), viewNothing), "View")
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
}

// pathOrdered answers two fixtures, the first's path sorting before the
// second's.
func pathOrdered(t *testing.T) (first, second *fixture) {
	t.Helper()
	a, b := newFixture(t), newFixture(t)
	if b.path < a.path {
		a, b = b, a
	}
	return a, b
}

// wantCrossFile fails unless err matches ErrReentrant with a message naming
// the refused call and the cross-file case.
func wantCrossFile(t *testing.T, err error, call, text string) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrReentrant) || !strings.Contains(err.Error(), call) || !strings.Contains(err.Error(), text) {
		t.Errorf("%s = %v, want ErrReentrant naming %s and %q", call, err, call, text)
	}
}

const (
	inRead     = "transaction on another file inside a read"
	outOfOrder = "write on another file out of path order"
)

func TestNestingOnAnotherFileAllowed(t *testing.T) {
	t.Run("a write in path order", func(t *testing.T) {
		a, b := pathOrdered(t)
		before := servedID(t, b.db)
		returnsWithin(t, "the nested Update on another file", func() {
			if err := a.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				return b.db.Update(tx.Context(), func(inner *bolttable.Tx) error {
					wantReentrant(t, a.db.View(inner.Context(), viewNothing), "View")
					wantReentrant(t, b.db.View(inner.Context(), viewNothing), "View")
					return b.users.Put(inner, 1, &user{Name: "b"})
				})
			}); err != nil {
				t.Errorf("an Update on B inside an Update on A = %v, want nil", err)
			}
		})
		if after := servedID(t, b.db); after != before+1 {
			t.Errorf("B's served transaction ID moved from %d to %d, want one commit", before, after)
		}
	})
	t.Run("a read inside a write", func(t *testing.T) {
		a, b := pathOrdered(t)
		for _, c := range []struct {
			name         string
			outer, inner *fixture
		}{{"B inside A", a, b}, {"A inside B", b, a}} {
			before := servedID(t, c.outer.db)
			returnsWithin(t, "the nested View on another file", func() {
				if err := c.outer.db.Update(t.Context(), func(tx *bolttable.Tx) error {
					if err := c.inner.db.View(tx.Context(), viewNothing); err != nil {
						t.Errorf("%s: the View = %v, want nil", c.name, err)
					}
					return c.outer.users.Put(tx, 1, &user{Name: "outer"})
				}); err != nil {
					t.Errorf("%s: the outer Update = %v, want nil", c.name, err)
				}
			})
			if after := servedID(t, c.outer.db); after != before+1 {
				t.Errorf("%s: the outer file's served transaction ID moved from %d to %d, want one commit", c.name, before, after)
			}
		}
	})
	t.Run("a write inside a ReadDB's read", func(t *testing.T) {
		live, other := newFixture(t), newFixture(t)
		closeDB(t, other.db)
		ro, err := bolttable.OpenReadOnly(t.Context(), other.path, readSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ro.Close(closeContext(t)) }()
		before := servedID(t, live.db)
		returnsWithin(t, "the Update inside a read-only View", func() {
			if err := ro.View(t.Context(), func(r *bolttable.ReadTx) error {
				return live.db.Update(r.Context(), func(tx *bolttable.Tx) error { return live.users.Put(tx, 1, &user{Name: "live"}) })
			}); err != nil {
				t.Errorf("an Update on the live file inside a ReadDB's View = %v, want nil", err)
			}
		})
		if after := servedID(t, live.db); after != before+1 {
			t.Errorf("the live file's served transaction ID moved from %d to %d, want one commit", before, after)
		}
	})
}

func TestCrossFileNestingRefused(t *testing.T) {
	a, b := pathOrdered(t)
	put := func(f *fixture) func(*bolttable.Tx) error {
		return func(tx *bolttable.Tx) error { return f.users.Put(tx, 90, &user{Name: "inner"}) }
	}
	// refusedInRead makes a View, an Update and a Batch on B from ctx, which
	// holds a read of A.
	refusedInRead := func(t *testing.T, ctx context.Context) {
		t.Helper()
		wantCrossFile(t, b.db.View(ctx, viewNothing), "View", inRead)
		wantCrossFile(t, b.db.Update(ctx, put(b)), "Update", inRead)
		wantCrossFile(t, b.db.Batch(ctx, put(b)), "Batch", inRead)
	}
	beforeA, beforeB := servedID(t, a.db), servedID(t, b.db)
	t.Run("inside a View", func(t *testing.T) {
		returnsWithin(t, "the calls on B", func() {
			if err := a.db.View(t.Context(), func(r *bolttable.ReadTx) error {
				refusedInRead(t, r.Context())
				_, err := r.Declarations()
				return err
			}); err != nil {
				t.Errorf("the outer View = %v, want it to stay usable", err)
			}
		})
	})
	t.Run("inside a delivery's read", func(t *testing.T) {
		delivered := make(chan struct{})
		returnsWithin(t, "the delivery", func() {
			if err := a.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				return tx.AfterCommit(func(ctx context.Context) {
					defer close(delivered)
					if err := a.db.View(ctx, func(r *bolttable.ReadTx) error {
						refusedInRead(t, r.Context())
						return nil
					}); err != nil {
						t.Errorf("the delivery's View = %v, want nil", err)
					}
				})
			}); err != nil {
				t.Fatal(err)
			}
			<-delivered
		})
	})
	t.Run("a write out of path order", func(t *testing.T) {
		held, release := make(chan struct{}), make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = a.db.Update(t.Context(), func(*bolttable.Tx) error {
				close(held)
				<-release
				return nil
			})
		})
		<-held
		returnsWithin(t, "the writes on A while A's writer is held", func() {
			if err := b.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				wantCrossFile(t, a.db.Update(tx.Context(), put(a)), "Update", outOfOrder)
				wantCrossFile(t, a.db.Batch(tx.Context(), put(a)), "Batch", outOfOrder)
				return nil
			}); err != nil {
				t.Errorf("the outer Update on B = %v, want nil", err)
			}
		})
		close(release)
		wg.Wait()
		beforeB++
	})
	t.Run("the opposite-order wait", func(t *testing.T) {
		// H holds B's writer until G answers and then reads A, so a G that
		// waited for B's writer inside its read of A would never answer.
		held, answered := make(chan struct{}), make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := b.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				close(held)
				<-answered
				return a.db.View(tx.Context(), viewNothing)
			}); err != nil {
				t.Errorf("H's Update on B = %v, want nil", err)
			}
		})
		<-held
		returnsWithin(t, "G's Update on B inside its read of A", func() {
			_ = a.db.View(t.Context(), func(r *bolttable.ReadTx) error {
				wantCrossFile(t, b.db.Update(r.Context(), put(b)), "Update", inRead)
				return nil
			})
		})
		close(answered)
		wg.Wait()
		beforeB++
	})
	t.Run("a Live forwarder", func(t *testing.T) {
		l, users := openLive(t, storeOptions())
		outer := newFixture(t)
		if l.Path() >= outer.path {
			t.Fatalf("the Live's path %s does not sort before %s", l.Path(), outer.path)
		}
		db, release, err := l.Pin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		oneAnswer := func(t *testing.T, call, text string, viaLive, direct error) {
			t.Helper()
			wantCrossFile(t, viaLive, call, text)
			if viaLive == nil || direct == nil || viaLive.Error() != direct.Error() {
				t.Errorf("Live.%s = %v, the DB's %s = %v, want one answer", call, viaLive, call, direct)
			}
		}
		returnsWithin(t, "the Live's calls", func() {
			_ = outer.db.View(t.Context(), func(r *bolttable.ReadTx) error {
				ctx := r.Context()
				oneAnswer(t, "View", inRead, l.View(ctx, viewNothing), db.View(ctx, viewNothing))
				oneAnswer(t, "Update", inRead, l.Update(ctx, putRow(users, 1, 1)), db.Update(ctx, putRow(users, 1, 1)))
				oneAnswer(t, "Batch", inRead, l.Batch(ctx, putRow(users, 1, 1)), db.Batch(ctx, putRow(users, 1, 1)))
				return nil
			})
			_ = outer.db.Update(t.Context(), func(tx *bolttable.Tx) error {
				ctx := tx.Context()
				oneAnswer(t, "Update", outOfOrder, l.Update(ctx, putRow(users, 1, 1)), db.Update(ctx, putRow(users, 1, 1)))
				oneAnswer(t, "Batch", outOfOrder, l.Batch(ctx, putRow(users, 1, 1)), db.Batch(ctx, putRow(users, 1, 1)))
				return nil
			})
		})
		if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
			if _, ok := bolttable.StoredRow(r, users, u64(1)); ok {
				t.Error("a refused write through the Live committed")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	if a2, b2 := servedID(t, a.db), servedID(t, b.db); a2 != beforeA || b2 != beforeB {
		t.Errorf("served transaction IDs A %d to %d, B %d to %d, want only the outer writes' commits", beforeA, a2, beforeB, b2)
	}
	view(t, b.db, func(r *bolttable.ReadTx) {
		if _, ok := bolttable.StoredRow(r, b.users, u64(90)); ok {
			t.Error("a refused write on B committed")
		}
	})
	view(t, a.db, func(r *bolttable.ReadTx) {
		if _, ok := bolttable.StoredRow(r, a.users, u64(90)); ok {
			t.Error("a refused write on A committed")
		}
	})
}

func TestWaitingCallsFromInsideAreReentrant(t *testing.T) {
	f := newFixture(t)
	closeFrom := func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return f.db.Close(ctx)
	}
	returnsWithin(t, "Close from a write transaction", func() {
		_ = f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
			wantReentrant(t, closeFrom(tx.Context()), "Close")
			return nil
		})
	})
	returnsWithin(t, "Close from a read transaction", func() {
		_ = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
			wantReentrant(t, closeFrom(r.Context()), "Close")
			return nil
		})
	})
	other := newFixture(t)
	returnsWithin(t, "Close from a transaction of another file", func() {
		_ = other.db.View(t.Context(), func(r *bolttable.ReadTx) error {
			if err := closeFrom(r.Context()); err != nil {
				t.Errorf("Close from a transaction of another file = %v, want nil", err)
			}
			return nil
		})
	})
	if err := f.db.View(t.Context(), viewNothing); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("View after the allowed Close = %v, want ErrClosed", err)
	}
	t.Run("from a delivery", waitingCallsFromDelivery)
	for name, arm := range waitingArms {
		t.Run(name, arm)
	}
}

// waitingArms are TestWaitingCallsFromInsideAreReentrant's arms over the
// waiting calls of other handles, appended from their test files.
var waitingArms = map[string]func(*testing.T){}

// leaseArms are TestLeaseWaitOnOwnPath's arms: each makes the lease calls
// try with ctx, a context of a store holding path's lease, and fails
// unless every one answers ErrLocked at once.
var leaseArms []func(t *testing.T, ctx context.Context, path string)

// waitingCallsFromDelivery is TestWaitingCallsFromInsideAreReentrant's
// arm over the contexts OnCommit and AfterCommit receive.
func waitingCallsFromDelivery(t *testing.T) {
	var db *bolttable.DB
	var got events
	closeFrom := func(hook string, ctx context.Context) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := db.Close(ctx); !errors.Is(err, bolttable.ErrReentrant) || !strings.Contains(err.Error(), "Close") {
			got.add("Close from %s = %v", hook, err)
		}
	}
	o := storeOptions()
	o.OnCommit = func(ctx context.Context, _ bolttable.Change) { closeFrom("OnCommit", ctx) }
	db, users := callbackStore(t, o)
	returnsWithin(t, "Close from a delivery", func() {
		if err := db.Update(t.Context(), afterCommit(users, 1, func(ctx context.Context) { closeFrom("AfterCommit", ctx) })); err != nil {
			t.Error(err)
		}
	})
	if g := got.all(); len(g) != 0 {
		t.Errorf("%q, want ErrReentrant naming Close", g)
	}
	if err := db.View(t.Context(), viewNothing); err != nil {
		t.Errorf("View after the refused Closes = %v, want the store still open", err)
	}
}

// aliasPath answers a path to the same store through a symlink to its
// parent directory.
func aliasPath(t *testing.T, path string) string {
	t.Helper()
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(filepath.Dir(path), alias); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(alias, filepath.Base(path))
}

func TestLeaseWaitOnOwnPath(t *testing.T) {
	f := newFixture(t)
	paths := map[string]string{"the store's path": f.path, "a parent-symlink alias": aliasPath(t, f.path)}
	free := filepath.Join(t.TempDir(), "free.db")
	wantOnce := func(t *testing.T, name string, err error) {
		t.Helper()
		if !errors.Is(err, bolttable.ErrLocked) || !strings.Contains(err.Error(), "once") {
			t.Errorf("%s = %v, want ErrLocked naming the single try", name, err)
		}
	}
	try := func(t *testing.T, marked context.Context) {
		ctx, cancel := context.WithTimeout(marked, 5*time.Second)
		defer cancel()
		o := storeOptions()
		o.LockWait = 5 * time.Second
		for what, p := range paths {
			start := time.Now()
			l, err := bolttable.LockPath(ctx, p)
			if l != nil {
				_ = l.Release()
			}
			wantOnce(t, "LockPath of "+what, err)
			db, err := bolttable.Open(ctx, p, readSchema(t), o)
			closeIfOpen(t, db)
			wantOnce(t, "Open of "+what, err)
			db, err = bolttable.Create(ctx, p, readSchema(t), o, nil)
			closeIfOpen(t, db)
			wantOnce(t, "Create of "+what, err)
			for _, arm := range leaseArms {
				arm(t, ctx, p)
			}
			ro, err := bolttable.OpenReadOnly(ctx, p, readSchema(t), bolttable.ReadOptions{})
			if ro != nil {
				_ = ro.Close(closeContext(t))
			}
			if !errors.Is(err, bolttable.ErrLocked) {
				t.Errorf("OpenReadOnly of %s = %v, want ErrLocked", what, err)
			}
			if d := time.Since(start); d > 2*time.Second {
				t.Errorf("the lease calls on %s took %v, want an answer at once", what, d)
			}
		}
		l, err := bolttable.LockPath(ctx, free)
		if err != nil {
			t.Errorf("LockPath of a free path = %v, want its lease", err)
			return
		}
		if err := l.Release(); err != nil {
			t.Error(err)
		}
	}
	returnsWithin(t, "the lease calls from an Update", func() {
		_ = f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
			try(t, tx.Context())
			return nil
		})
	})
	returnsWithin(t, "the lease calls from a View", func() {
		_ = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
			try(t, r.Context())
			return nil
		})
	})
	for name, arm := range leaseContexts {
		returnsWithin(t, "the lease calls from "+name, func() { arm(t, try) })
	}
}

// leaseContexts are TestLeaseWaitOnOwnPath's arms over other marked
// contexts: each runs try with such a context.
var leaseContexts = map[string]func(t *testing.T, try func(*testing.T, context.Context)){}

func TestBatchMemberRefusesWriteOnAnotherFile(t *testing.T) {
	a, b := newFixture(t), newFixture(t)
	defer bolttable.SetBatchBounds(2, time.Minute)()
	before := servedID(t, b.db)
	var mu sync.Mutex
	var answers []error
	var viewErrs []error
	runs := 0
	member := func(tx *bolttable.Tx) error {
		err := b.db.Update(tx.Context(), func(inner *bolttable.Tx) error { return b.users.Put(inner, 1, &user{Name: "b"}) })
		verr := b.db.View(tx.Context(), viewNothing)
		mu.Lock()
		defer mu.Unlock()
		answers, viewErrs = append(answers, err), append(viewErrs, verr)
		runs++
		if runs == 2 {
			return errors.New("fails its rerun, so it runs alone")
		}
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := a.db.Batch(t.Context(), member); err != nil {
			t.Errorf("the member's Batch = %v, want nil from its solo run", err)
		}
	})
	waitFor(t, "the member's join", func() bool { return bolttable.FormingMembers(a.db) == 1 })
	failed := false
	wg.Go(func() {
		_ = a.db.Batch(t.Context(), func(*bolttable.Tx) error {
			mu.Lock()
			defer mu.Unlock()
			if !failed {
				failed = true
				return errors.New("the sibling fails once")
			}
			return nil
		})
	})
	wg.Wait()
	if len(answers) != 3 {
		t.Fatalf("the member ran %d times, want the group run, the rerun and the solo run", len(answers))
	}
	for i, err := range answers {
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("run %d: Update on another file = %v, want ErrMisuse", i, err)
		}
		if viewErrs[i] != nil {
			t.Errorf("run %d: View on another file = %v, want nil", i, viewErrs[i])
		}
	}
	if after := servedID(t, b.db); after != before {
		t.Errorf("B's served transaction ID moved from %d to %d, want no commit", before, after)
	}
	if err := a.db.Update(t.Context(), func(tx *bolttable.Tx) error {
		return b.db.Update(tx.Context(), func(inner *bolttable.Tx) error { return b.users.Put(inner, 1, &user{Name: "b"}) })
	}); err != nil {
		t.Fatal(err)
	}
	if after := servedID(t, b.db); after != before+1 {
		t.Errorf("B's served transaction ID moved from %d to %d after an Update's write, want one commit", before, after)
	}
}
