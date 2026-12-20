package bolttable_test

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"go.etcd.io/bbolt"
)

func init() {
	sentinels = append(sentinels,
		sentinelRow{"ErrClearUnacknowledged", bolttable.ErrClearUnacknowledged, "", refused},
		sentinelRow{"ErrUpgrade", bolttable.ErrUpgrade, unwritable, writeFault},
	)
	typedErrors = append(typedErrors, typedRow{
		name: "ClearRefusedError",
		err: &bolttable.ClearRefusedError{Blocks: []bolttable.ClearBlock{
			{Namespace: "app", Table: "app.t", Why: "stored-kept"},
			{Namespace: "app", Table: "app.u", Why: "unknown"},
		}},
		match:   bolttable.ErrNewerBuild,
		class:   bolttable.ClassNewer,
		outcome: refused,
		parts:   []string{"app.t", "stored-kept", "app.u", "unknown"},
	})
	txDoneCases = append(txDoneCases,
		txDoneCase{name: "Tx.Clear", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			return tx.Clear(f.users)
		}},
		txDoneCase{name: "ReadTx.TableGeneration", call: func(f *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			_, err := r.TableGeneration(f.users)
			return err
		}},
		txDoneCase{name: "Tx.Read().TableGeneration", call: func(f *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			_, err := tx.Read().TableGeneration(f.users)
			return err
		}},
	)
}

// clearHooks is what the declared functions and BeforeCommit of
// txClearContract call while a test arms them: each runs try once and
// records its answer.
type clearHooks struct {
	try func() error
	got []error
	mu  sync.Mutex
}

func (h *clearHooks) arm(try func() error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.try, h.got = try, nil
}

func (h *clearHooks) fire() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.try != nil {
		h.got = append(h.got, h.try())
		h.try = nil
	}
}

func (h *clearHooks) answers() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.got)
}

// txClearContract is the clearable namespace app (app.t and app.v in group
// app.g, app.c a cascade child of app.t, app.w outside every closure) and
// the kept namespace app.k (app.k1, whose index by_n and cascade k1_w into
// app.w call h).
func txClearContract(h *clearHooks) contract {
	return contract{
		namespaces: []cns{{id: "app", clearable: true}, {id: "app.k"}},
		tables: []ctable{
			{ns: "app", id: "app.t", prefix: 1, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}},
			{ns: "app", id: "app.c", prefix: 2, rev: "a"},
			{ns: "app", id: "app.v", prefix: 3, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}},
			{ns: "app", id: "app.w", prefix: 4, rev: "a"},
			{ns: "app.k", id: "app.k1", prefix: 5, rev: "a"},
		},
	}.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.t"], tables["app.c"], "owns", "c1")
		entries := func(k uint64, v *row) ([]bolttable.Entry, error) {
			h.fire()
			return rowEntries(k, v)
		}
		if _, err := bolttable.DefineIndex(tables["app.k1"], "by_n", bolttable.IndexOptions{Revision: "i1"}, entries); err != nil {
			t.Fatal(err)
		}
		prefix := func(k uint64) []byte {
			h.fire()
			return rowKey(k)
		}
		if _, err := bolttable.DefineCascadePrefix(tables["app.k1"], tables["app.w"], "k1_w", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c1"}); err != nil {
			t.Fatal(err)
		}
	})
}

// bind binds an Op at now to tx.
func bind(tx *bolttable.Tx, now time.Time) error { return tx.SetOp(bolttable.Op{Now: now}) }

// ackAll acknowledges every entry PendingResets lists in tx.
func ackAll(tx *bolttable.Tx) error {
	entries, err := tx.Read().PendingResets()
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := tx.AckClear(e.Namespace, e.Table, e.Generation); err != nil {
			return err
		}
	}
	return nil
}

// rowN answers row k of tb in db and whether it is stored.
func rowN(t *testing.T, db *bolttable.DB, tb *bolttable.Table[uint64, row], k uint64) (int, bool) {
	t.Helper()
	var v row
	var found bool
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if v, found, err = tb.Get(r, k); err != nil {
			t.Fatalf("Get %d: %v", k, err)
		}
	})
	return v.N, found
}

// wantUncleared requires every table of db to hold its row 1 and no entry
// to be pending.
func wantUncleared(t *testing.T, db *bolttable.DB, tables map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	for _, id := range slices.Sorted(maps.Keys(tables)) {
		if _, ok := rowN(t, db, tables[id], 1); !ok {
			t.Errorf("%s lost its row 1", id)
		}
	}
	if p := pendingOf(t, db); len(p) != 0 {
		t.Errorf("PendingResets = %+v, want none", p)
	}
}

// reentrantArm makes Tx.Clear of app.t from one callback context of
// txClearContract's store in tx and answers what it answered.
type reentrantArm struct {
	run  func(t *testing.T, db *bolttable.DB, tables map[string]*bolttable.Table[uint64, row], h *clearHooks, tx *bolttable.Tx) error
	name string
}

var reentrantArms = []reentrantArm{
	{name: "a declared function", run: func(t *testing.T, _ *bolttable.DB, tables map[string]*bolttable.Table[uint64, row], h *clearHooks, tx *bolttable.Tx) error {
		h.arm(func() error { return tx.Clear(tables["app.t"]) })
		if err := tables["app.k1"].Put(tx, 9, &row{N: 9}); err != nil {
			t.Fatalf("the Put whose index function cleared: %v", err)
		}
		return firstAnswer(t, h)
	}},
	{name: "a cascade", run: func(t *testing.T, _ *bolttable.DB, tables map[string]*bolttable.Table[uint64, row], h *clearHooks, tx *bolttable.Tx) error {
		h.arm(func() error { return tx.Clear(tables["app.t"]) })
		if _, err := tables["app.k1"].Delete(tx, 2); err != nil {
			t.Fatalf("the Delete whose cascade cleared: %v", err)
		}
		return firstAnswer(t, h)
	}},
	{name: "an open iteration", run: func(t *testing.T, _ *bolttable.DB, tables map[string]*bolttable.Table[uint64, row], _ *clearHooks, tx *bolttable.Tx) error {
		var got error
		if err := tables["app.w"].Scan(tx.Read(), bolttable.Range{}, func(uint64, *row) (bool, error) {
			got = tx.Clear(tables["app.t"])
			return false, nil
		}); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		return got
	}},
}

func firstAnswer(t *testing.T, h *clearHooks) error {
	t.Helper()
	got := h.answers()
	if len(got) != 1 {
		t.Fatalf("the hook ran %d times, want once", len(got))
	}
	return got[0]
}

// runReentrantArms runs every arm of reentrantArms in its own store: each
// answers ErrReentrant, clears nothing, and a Put after it in the same
// transaction commits.
func runReentrantArms(t *testing.T) {
	for _, a := range reentrantArms {
		t.Run(a.name, func(t *testing.T) {
			h := &clearHooks{}
			c := txClearContract(h)
			s, tables := declareRows(t, c)
			db, _ := txClearStoreOf(t, c, s, bolttable.Options{})
			var got error
			if err := update(t, db, func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				got = a.run(t, db, tables, h, tx)
				return tables["app.k1"].Put(tx, 7, &row{N: 7})
			}); err != nil {
				t.Fatalf("the transaction after the refusal = %v, want it to commit", err)
			}
			if !errors.Is(got, bolttable.ErrReentrant) {
				t.Errorf("Tx.Clear from %s = %v, want ErrReentrant", a.name, got)
			}
			if _, ok := rowN(t, db, tables["app.k1"], 7); !ok {
				t.Error("the Put after the refusal did not commit")
			}
			for _, id := range []string{"app.t", "app.c", "app.v"} {
				if _, ok := rowN(t, db, tables[id], 1); !ok {
					t.Errorf("%s lost its row 1", id)
				}
			}
			if p := pendingOf(t, db); len(p) != 0 {
				t.Errorf("PendingResets = %+v, want none", p)
			}
		})
	}
}

// declareRows declares c and answers its schema with its row tables by ID.
func declareRows(t *testing.T, c contract) (*bolttable.Schema, map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	s, all := c.declare(t)
	rows := map[string]*bolttable.Table[uint64, row]{}
	for id, tb := range all {
		if rt, ok := tb.(*bolttable.Table[uint64, row]); ok {
			rows[id] = rt
		}
	}
	return s, rows
}

// txClearStoreOf's tables each hold rows 1 and 2; the DB closes when the
// test ends.
func txClearStoreOf(t *testing.T, c contract, s *bolttable.Schema, o bolttable.Options) (*bolttable.DB, string) {
	t.Helper()
	path := createContract(t, c)
	for _, d := range c.tables {
		putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`, 2: `{"n":1}`})
	}
	o.Name = "app"
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), path, s, o) })
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closeAtEnd(t, db)
	return db, path
}

// newTxClearStore is txClearStoreOf over txClearContract.
func newTxClearStore(t *testing.T, o bolttable.Options) (*bolttable.DB, map[string]*bolttable.Table[uint64, row], string) {
	t.Helper()
	c := txClearContract(&clearHooks{})
	s, tables := declareRows(t, c)
	db, path := txClearStoreOf(t, c, s, o)
	return db, tables, path
}

func TestTxClear(t *testing.T) {
	t.Run("misuse", func(t *testing.T) {
		other := mustSchema(t, "other")
		foreign := mustTable(t, mustNamespace(t, other, "app", bolttable.NamespaceOptions{ID: "app", Clearable: true}), 1, "app.t", bolttable.TableOptions{ID: "app.t"})
		for _, c := range []struct {
			call func(tx *bolttable.Tx, tables map[string]*bolttable.Table[uint64, row]) error
			name string
		}{
			{name: "no tables", call: func(tx *bolttable.Tx, _ map[string]*bolttable.Table[uint64, row]) error { return tx.Clear() }},
			{name: "a table named twice", call: func(tx *bolttable.Tx, tb map[string]*bolttable.Table[uint64, row]) error {
				return tx.Clear(tb["app.t"], tb["app.t"])
			}},
			{name: "a table of another schema", call: func(tx *bolttable.Tx, _ map[string]*bolttable.Table[uint64, row]) error { return tx.Clear(foreign) }},
			{name: "a kept table", call: func(tx *bolttable.Tx, tb map[string]*bolttable.Table[uint64, row]) error {
				return tx.Clear(tb["app.k1"])
			}},
			{name: "a call after a Put", call: func(tx *bolttable.Tx, tb map[string]*bolttable.Table[uint64, row]) error {
				if err := tb["app.w"].Put(tx, 8, &row{N: 8}); err != nil {
					return err
				}
				return tx.Clear(tb["app.t"])
			}},
			{name: "a second Tx.Clear", call: func(tx *bolttable.Tx, tb map[string]*bolttable.Table[uint64, row]) error {
				if err := tx.Clear(tb["app.t"]); err != nil {
					return err
				}
				err := tx.Clear(tb["app.w"])
				if ackErr := ackAll(tx); ackErr != nil {
					return ackErr
				}
				return err
			}},
		} {
			t.Run(c.name, func(t *testing.T) {
				db, tables, _ := newTxClearStore(t, bolttable.Options{})
				var got error
				if err := update(t, db, func(tx *bolttable.Tx) error {
					if err := bind(tx, time.Now()); err != nil {
						return err
					}
					got = c.call(tx, tables)
					return tables["app.k1"].Put(tx, 7, &row{N: 7})
				}); err != nil {
					t.Fatalf("the transaction after the refusal = %v, want it to commit", err)
				}
				if !errors.Is(got, bolttable.ErrMisuse) {
					t.Errorf("Tx.Clear = %v, want ErrMisuse", got)
				}
				if _, ok := rowN(t, db, tables["app.k1"], 7); !ok {
					t.Error("the Put after the refusal did not commit")
				}
				if _, ok := rowN(t, db, tables["app.w"], 1); !ok {
					t.Error("app.w lost its row 1")
				}
			})
		}
	})
	t.Run("inside Batch", func(t *testing.T) {
		db, tables, _ := newTxClearStore(t, bolttable.Options{})
		var mu sync.Mutex
		var got []error
		if err := db.Batch(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			err := tx.Clear(tables["app.t"])
			mu.Lock()
			got = append(got, err)
			mu.Unlock()
			return tables["app.k1"].Put(tx, 7, &row{N: 7})
		}); err != nil {
			t.Fatalf("the Batch after the refusal = %v, want it to commit", err)
		}
		for _, err := range got {
			if !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("Tx.Clear inside Batch = %v, want ErrMisuse", err)
			}
		}
		wantUncleared(t, db, tables)
	})
	t.Run("from OnCommit", func(t *testing.T) {
		var armed atomic.Pointer[func(ctx context.Context) error]
		answered := make(chan error, 1)
		db, tables, _ := newTxClearStore(t, bolttable.Options{OnCommit: func(ctx context.Context, _ bolttable.Change) {
			if try := armed.Swap(nil); try != nil {
				answered <- (*try)(ctx)
			}
		}})
		try := func(ctx context.Context) error {
			return db.Update(ctx, func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				return tx.Clear(tables["app.t"])
			})
		}
		armed.Store(&try)
		if err := update(t, db, putRow(tables["app.k1"], 7, 7)); err != nil {
			t.Fatal(err)
		}
		if err := await(t, answered, "the clear from OnCommit"); !errors.Is(err, bolttable.ErrReentrant) {
			t.Errorf("a clear from OnCommit = %v, want ErrReentrant", err)
		}
		wantUncleared(t, db, tables)
	})
	t.Run("reentrant", runReentrantArms)
	t.Run("refused by the stored contract", func(t *testing.T) {
		t.Run("stored-kept", func(t *testing.T) {
			db, tables, path := newTxClearStore(t, bolttable.Options{})
			kept := ungrouped(txClearContract(&clearHooks{})).kind("app", false)
			gens := map[string]uint64{"app.t": 1, "app.c": 1, "app.v": 1, "app.w": 1}
			if err := update(t, db, func(tx *bolttable.Tx) error {
				return bolttable.PutStoredManifest(tx, "app", bolttable.EncodeManifest(kept.schema(t), "app", gens))
			}); err != nil {
				t.Fatal(err)
			}
			wantClearRefused(t, db, path, tables, []bolttable.ClearBlock{
				{Namespace: "app", Table: "app.c", Why: "stored-kept"},
				{Namespace: "app", Table: "app.t", Why: "stored-kept"},
				{Namespace: "app", Table: "app.v", Why: "stored-kept"},
			})
		})
		t.Run("unknown", func(t *testing.T) {
			h := &clearHooks{}
			stored := txClearContract(h)
			stored.tables = append(slices.Clone(stored.tables), ctable{ns: "app", id: "app.u", prefix: 6, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}})
			path := createContract(t, stored)
			for _, d := range stored.tables {
				putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`, 2: `{"n":1}`})
			}
			s, tables := declareRows(t, txClearContract(h))
			db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
			if err != nil {
				t.Fatalf("Open without app.u: %v", err)
			}
			closeAtEnd(t, db)
			wantClearRefused(t, db, path, tables, []bolttable.ClearBlock{{Namespace: "app", Table: "[*]", Why: "unknown"}})
		})
	})
	t.Run("a clean run", testTxClearCleanRun)
	t.Run("unacknowledged", func(t *testing.T) {
		for _, c := range []struct {
			name string
			acks int
		}{{"no AckClear", 0}, {"one of three acknowledged", 1}} {
			t.Run(c.name, func(t *testing.T) {
				db, tables, path := newTxClearStore(t, bolttable.Options{})
				dir := filepath.Dir(path)
				before := snapshot(t, dir)
				err := update(t, db, func(tx *bolttable.Tx) error {
					if err := bind(tx, time.Now()); err != nil {
						return err
					}
					if err := tx.Clear(tables["app.t"]); err != nil {
						return err
					}
					entries, err := tx.Read().PendingResets()
					if err != nil {
						return err
					}
					for _, e := range entries[:c.acks] {
						if err := tx.AckClear(e.Namespace, e.Table, e.Generation); err != nil {
							return err
						}
					}
					return tables["app.k1"].Put(tx, 1, &row{N: 2})
				})
				if !errors.Is(err, bolttable.ErrClearUnacknowledged) {
					t.Fatalf("the commit = %v, want ErrClearUnacknowledged", err)
				}
				sameTree(t, dir, before)
				wantUncleared(t, db, tables)
				if n, _ := rowN(t, db, tables["app.k1"], 1); n != 1 {
					t.Errorf("the rolled-back reconciliation left app.k1's row at n %d, want 1", n)
				}
			})
		}
		t.Run("an open's pending entry", func(t *testing.T) {
			h := &clearHooks{}
			c := txClearContract(h)
			path := createContract(t, c)
			for _, d := range c.tables {
				putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`})
			}
			build := revised(c, "app.w", "b")
			s, tables := declareRows(t, build)
			db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
			if err != nil {
				t.Fatal(err)
			}
			closeAtEnd(t, db)
			if err := update(t, db, func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				if err := tx.Clear(tables["app.t"]); err != nil {
					return err
				}
				entries, err := tx.Read().PendingResets()
				if err != nil {
					return err
				}
				for _, e := range entries {
					if e.Table != "app.w" {
						if err := tx.AckClear(e.Namespace, e.Table, e.Generation); err != nil {
							return err
						}
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("a clear that acknowledged its own entries = %v, want it to commit with the open's entry pending", err)
			}
			p := pendingOf(t, db)
			if len(p) != 1 || p[0].Table != "app.w" || p[0].Reason != bolttable.ClearCodec {
				t.Errorf("PendingResets = %+v, want the open's codec entry of app.w alone", p)
			}
		})
	})
	t.Run("an unknown commit", testTxClearCommitUnknown)
}

// ungrouped answers c with no table in a ClearGroup.
func ungrouped(c contract) contract {
	out := c
	out.tables = slices.Clone(c.tables)
	for i := range out.tables {
		out.tables[i].o.ClearGroup = ""
	}
	return out
}

// wantClearRefused requires Tx.Clear of app.t in db to answer a
// *ClearRefusedError with blocks that matches ErrNewerBuild and classes
// newer, as a clean refusal: no bucket written, the transaction usable and
// a Put after it committing; a transaction that returns the refusal leaves
// the directory byte-identical.
func wantClearRefused(t *testing.T, db *bolttable.DB, path string, tables map[string]*bolttable.Table[uint64, row], blocks []bolttable.ClearBlock) {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	err := update(t, db, func(tx *bolttable.Tx) error {
		if err := bind(tx, time.Now()); err != nil {
			return err
		}
		return tx.Clear(tables["app.t"])
	})
	ce, ok := errors.AsType[*bolttable.ClearRefusedError](err)
	if !ok {
		t.Fatalf("Tx.Clear = %v, want a *ClearRefusedError", err)
	}
	if !slices.Equal(ce.Blocks, blocks) {
		t.Errorf("Blocks = %+v, want %+v", ce.Blocks, blocks)
	}
	if !errors.Is(err, bolttable.ErrNewerBuild) {
		t.Errorf("errors.Is(%v, ErrNewerBuild) = false", err)
	}
	if c, ok := bolttable.OutageClass(err); !ok || c != bolttable.ClassNewer {
		t.Errorf("OutageClass = %q, %v, want newer", c, ok)
	}
	sameTree(t, dir, before)
	var refusal error
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if err := bind(tx, time.Now()); err != nil {
			return err
		}
		var writes []string
		restore := bolttable.SetBucketWriteRecorder(func(b string) { writes = append(writes, b) })
		t.Cleanup(restore)
		refusal = tx.Clear(tables["app.t"])
		restore()
		if len(writes) != 0 {
			t.Errorf("the refused clear wrote buckets %q", writes)
		}
		if tx.Err() != nil {
			t.Errorf("Tx.Err = %v after the refusal, want nil", tx.Err())
		}
		return tables["app.k1"].Put(tx, 7, &row{N: 7})
	}); err != nil {
		t.Fatalf("the transaction after the refusal = %v, want it to commit", err)
	}
	if _, ok := errors.AsType[*bolttable.ClearRefusedError](refusal); !ok {
		t.Errorf("the second Tx.Clear = %v, want a *ClearRefusedError", refusal)
	}
	if _, ok := rowN(t, db, tables["app.k1"], 7); !ok {
		t.Error("the Put after the refusal did not commit")
	}
	for _, id := range []string{"app.t", "app.c", "app.v"} {
		if _, ok := rowN(t, db, tables[id], 1); !ok {
			t.Errorf("%s lost its row 1", id)
		}
	}
	if p := pendingOf(t, db); len(p) != 0 {
		t.Errorf("PendingResets = %+v, want none", p)
	}
}

// testTxClearCleanRun is TestTxClear's clean run: one Update clears app.t's
// closure, reconciles a kept row and acknowledges each entry; a read held
// across the commit sees the state before it, one begun after it the state
// after it; the retired area empties with no reopen, no copy is taken and
// the epoch stays.
func testTxClearCleanRun(t *testing.T) {
	db, tables, path := newTxClearStore(t, bolttable.Options{})
	epoch := db.Epoch()
	copiesBefore := listDir(t, copiesOf(path))
	now := time.Now().Add(-time.Hour).Truncate(time.Second)
	held, release, seen := make(chan struct{}), make(chan struct{}), make(chan string, 4)
	go func() {
		_ = db.View(t.Context(), func(r *bolttable.ReadTx) error {
			close(held)
			<-release
			if _, ok, _ := tables["app.t"].Get(r, 1); !ok {
				seen <- "a read held across the commit lost app.t's row 1"
			}
			if v, _, _ := tables["app.k1"].Get(r, 1); v.N != 1 {
				seen <- "a read held across the commit saw the reconciled kept row"
			}
			close(seen)
			return nil
		})
	}()
	<-held
	var entries []bolttable.JournalEntry
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if err := bind(tx, now); err != nil {
			return err
		}
		if err := tx.Clear(tables["app.t"]); err != nil {
			return err
		}
		var err error
		if entries, err = tx.Read().PendingResets(); err != nil {
			return err
		}
		if _, ok, err := tables["app.t"].Get(tx.Read(), 1); err != nil || ok {
			t.Errorf("app.t's row 1 inside the clearing transaction: found %v, %v; want cleared", ok, err)
		}
		if err := tables["app.k1"].Put(tx, 1, &row{N: 2}); err != nil {
			return err
		}
		if err := tables["app.t"].Put(tx, 5, &row{N: 5}); err != nil {
			return err
		}
		return ackAll(tx)
	}); err != nil {
		t.Fatalf("the clearing Update = %v", err)
	}
	close(release)
	for msg := range seen {
		t.Error(msg)
	}
	want := map[string]struct {
		reason bolttable.ClearReason
		cause  string
	}{"app.t": {bolttable.ClearRequested, ""}, "app.c": {bolttable.ClearCascade, "app.t"}, "app.v": {bolttable.ClearGrouped, "app.t"}}
	if len(entries) != len(want) {
		t.Errorf("PendingResets in the clearing transaction = %+v, want %d entries", entries, len(want))
	}
	for _, e := range entries {
		w, ok := want[e.Table]
		switch {
		case !ok:
			t.Errorf("an entry for %s, outside the closure", e.Table)
		case e.Reason != w.reason || e.Cause != w.cause || e.Namespace != "app":
			t.Errorf("%s's entry = %+v, want reason %q, cause %q", e.Table, e, w.reason, w.cause)
		case !e.At.Equal(now):
			t.Errorf("%s's entry At = %v, want the bound Op's Now %v", e.Table, e.At, now)
		case [16]byte(e.Generation[:16]) != epoch || tableHalf(e.Generation) != 2:
			t.Errorf("%s's Generation = %x, want the open's epoch and table generation 2", e.Table, e.Generation)
		}
	}
	for _, id := range []string{"app.c", "app.v"} {
		if _, ok := rowN(t, db, tables[id], 1); ok {
			t.Errorf("%s still holds row 1 after the clear", id)
		}
	}
	if _, ok := rowN(t, db, tables["app.t"], 5); !ok {
		t.Error("the write to app.t after its clear did not commit")
	}
	if _, ok := rowN(t, db, tables["app.w"], 1); !ok {
		t.Error("app.w, outside the closure, lost its row 1")
	}
	if n, _ := rowN(t, db, tables["app.k1"], 1); n != 2 {
		t.Errorf("the reconciled kept row has n %d, want 2", n)
	}
	if p := pendingOf(t, db); len(p) != 0 {
		t.Errorf("PendingResets after the commit = %+v, want none", p)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatalf("the retired area's deletion: %v", err)
	}
	if db.Epoch() != epoch {
		t.Errorf("DB.Epoch moved from %x to %x across Tx.Clear", epoch, db.Epoch())
	}
	if got := listDir(t, copiesOf(path)); !slices.Equal(got, copiesBefore) {
		t.Errorf("copies/ = %q after Tx.Clear, want %q", got, copiesBefore)
	}
	closeDB(t, db)
	if keys, buckets := retiredKeys(t, path); keys != 0 || buckets {
		t.Errorf("retired/ holds %d keys (buckets %v) after the deletion, want it empty", keys, buckets)
	}
}

// listDir answers the names in dir, none when it does not exist.
func listDir(t *testing.T, dir string) []string {
	t.Helper()
	des, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, de := range des {
		out = append(out, de.Name())
	}
	return out
}

// testTxClearCommitUnknown is TestTxClear's Faults.AfterMeta arm: the
// clearing commit answers ErrCommitUnknown and fences the Live; after
// Live.Reopen the image holding the commit has the closure cleared and no
// entry pending, and an image taken before it has every row and no entry.
func testTxClearCommitUnknown(t *testing.T) {
	h := &clearHooks{}
	c := txClearContract(h)
	s, tables := declareRows(t, c)
	path := createContract(t, c)
	for _, d := range c.tables {
		putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`})
	}
	var f metaFault
	l := newLive(t, path, s, bolttabletest.WithFaults(bolttable.Options{Name: "app"}, f.faults()))
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	image := filepath.Join(t.TempDir(), "x.db")
	if err := os.WriteFile(image, fileBytes(t, path), 0o600); err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	err := returns(t, "the Update", func() error {
		return l.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(tables["app.t"]); err != nil {
				return err
			}
			if err := tables["app.k1"].Put(tx, 1, &row{N: 2}); err != nil {
				return err
			}
			return ackAll(tx)
		})
	})
	f.armed.Store(false)
	wantUnknown(t, "the clearing commit", err)
	if !errors.Is(l.Err(), bolttable.ErrWriteFenced) {
		t.Errorf("Live.Err = %v after the unknown commit, want the fence", l.Err())
	}
	if err := l.Reopen(closeContext(t)); err != nil {
		t.Fatalf("Live.Reopen: %v", err)
	}
	if err := returns(t, "the View", func() error {
		return l.View(t.Context(), func(r *bolttable.ReadTx) error {
			if p, err := r.PendingResets(); err != nil || len(p) != 0 {
				t.Errorf("PendingResets after the reopen = %+v, %v; want none", p, err)
			}
			for _, id := range []string{"app.t", "app.c", "app.v"} {
				if _, ok, err := tables[id].Get(r, 1); err != nil || ok {
					t.Errorf("%s's row 1 after the reopen: found %v, %v; want cleared", id, ok, err)
				}
			}
			if v, _, err := tables["app.k1"].Get(r, 1); err != nil || v.N != 2 {
				t.Errorf("the kept row after the reopen = %+v, %v; want n 2", v, err)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
		return bolttable.Open(t.Context(), image, s, bolttable.Options{Name: "app"})
	})
	if err != nil {
		t.Fatalf("Open of the image before the commit: %v", err)
	}
	closeAtEnd(t, db)
	wantUncleared(t, db, tables)
}

func TestTxClearContexts(t *testing.T) {
	t.Run("an OnOpen hook", func(t *testing.T) {
		h := &clearHooks{}
		c := txClearContract(h)
		s, tables := declareRows(t, c)
		path := createContract(t, c)
		for _, d := range c.tables {
			putRows(t, path, d.ns, d.id, map[uint64]string{1: `{"n":1}`})
		}
		l := newLive(t, path, s, bolttable.Options{Name: "app"})
		if err := l.OnOpen(func(ctx context.Context, db *bolttable.DB, _ bolttable.Report) error {
			return db.Update(ctx, func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				if err := tx.Clear(tables["app.t"]); err != nil {
					return err
				}
				return ackAll(tx)
			})
		}); err != nil {
			t.Fatal(err)
		}
		if err := l.Open(t.Context()); err != nil {
			t.Fatalf("Open with a clearing OnOpen hook: %v", err)
		}
		if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
			for _, id := range []string{"app.t", "app.c", "app.v"} {
				if _, ok, err := tables[id].Get(r, 1); err != nil || ok {
					t.Errorf("%s's row 1 at the first admitted call: found %v, %v; want cleared", id, ok, err)
				}
			}
			if p, err := r.PendingResets(); err != nil || len(p) != 0 {
				t.Errorf("PendingResets = %+v, %v; want none", p, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("no Op bound", func(t *testing.T) {
		db, tables, _ := newTxClearStore(t, bolttable.Options{})
		if err := update(t, db, func(tx *bolttable.Tx) error {
			if err := tx.Clear(tables["app.t"]); !errors.Is(err, bolttable.ErrNoOp) {
				t.Errorf("Tx.Clear with no Op = %v, want ErrNoOp", err)
			}
			if p, err := tx.Read().PendingResets(); err != nil || len(p) != 0 {
				t.Errorf("PendingResets after the ErrNoOp refusal = %+v, %v; want none", p, err)
			}
			if _, ok, err := tables["app.t"].Get(tx.Read(), 1); err != nil || !ok {
				t.Errorf("app.t's row 1 after the ErrNoOp refusal: found %v, %v; want kept", ok, err)
			}
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(tables["app.t"]); err != nil {
				return err
			}
			return ackAll(tx)
		}); err != nil {
			t.Fatalf("SetOp and Tx.Clear after ErrNoOp = %v, want a commit", err)
		}
		if _, ok := rowN(t, db, tables["app.t"], 1); ok {
			t.Error("app.t kept its row 1 after the clear committed")
		}
	})
	t.Run("BeforeCommit", func(t *testing.T) {
		h := &clearHooks{}
		c := txClearContract(h)
		s, tables := declareRows(t, c)
		db, _ := txClearStoreOf(t, c, s, bolttable.Options{BeforeCommit: func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) {
			h.fire()
			return nil, nil
		}})
		if err := update(t, db, func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			h.arm(func() error { return tx.Clear(tables["app.t"]) })
			return tables["app.k1"].Put(tx, 7, &row{N: 7})
		}); err != nil {
			t.Fatalf("the transaction whose BeforeCommit cleared = %v, want it to commit", err)
		}
		if err := firstAnswer(t, h); !errors.Is(err, bolttable.ErrReentrant) {
			t.Errorf("Tx.Clear from BeforeCommit = %v, want ErrReentrant", err)
		}
		wantUncleared(t, db, tables)
	})
	t.Run("callbacks", runReentrantArms)
}

func TestTableGenerationAnswers(t *testing.T) {
	t.Run("a stored table", func(t *testing.T) {
		db, tables, _ := newTxClearStore(t, bolttable.Options{})
		view(t, db, func(r *bolttable.ReadTx) {
			g, err := r.TableGeneration(tables["app.t"])
			if err != nil {
				t.Fatalf("TableGeneration: %v", err)
			}
			if [16]byte(g[:16]) != db.Epoch() || tableHalf(g) != 1 {
				t.Errorf("TableGeneration = %x, want the open's epoch and table generation 1", g)
			}
		})
	})
	t.Run("a table of another schema", func(t *testing.T) {
		db, _, _ := newTxClearStore(t, bolttable.Options{})
		other := mustSchema(t, "other")
		foreign := mustTable(t, mustNamespace(t, other, "app", bolttable.NamespaceOptions{ID: "app", Clearable: true}), 1, "app.t", bolttable.TableOptions{ID: "app.t"})
		view(t, db, func(r *bolttable.ReadTx) {
			if _, err := r.TableGeneration(foreign); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("TableGeneration of another schema's table = %v, want ErrMisuse", err)
			}
		})
	})
	t.Run("a table the file does not store, read-only", func(t *testing.T) {
		h := &clearHooks{}
		c := txClearContract(h)
		path := createContract(t, c)
		build := c
		build.tables = append(slices.Clone(c.tables), ctable{ns: "app", id: "app.x", prefix: 6, rev: "a"})
		s, tables := declareRows(t, build)
		r, err := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{})
		if err != nil {
			t.Fatalf("OpenReadOnly: %v", err)
		}
		closeAtEnd(t, r)
		if err := r.View(t.Context(), func(rt *bolttable.ReadTx) error {
			if _, err := rt.TableGeneration(tables["app.x"]); !errors.Is(err, bolttable.ErrUpgradePending) {
				t.Errorf("TableGeneration of a table the file does not store = %v, want ErrUpgradePending", err)
			}
			g, err := rt.TableGeneration(tables["app.t"])
			if err != nil || [16]byte(g[:16]) != r.Epoch() || tableHalf(g) != 1 {
				t.Errorf("TableGeneration of a stored table = %x, %v; want the read open's epoch and table generation 1", g, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

// TestTxClearAgainBeforeTheRetiredAreaGoes clears a table twice while the
// first clear's retired bucket still stands: each clear takes its own
// attempt number, so the second never meets the first's bucket, and a
// deletion that stopped for good, crashed or out of retries, stays
// stopped until the next open.
func TestTxClearAgainBeforeTheRetiredAreaGoes(t *testing.T) {
	for _, c := range []struct {
		name  string
		fault error
		txs   int32
	}{{"after a crash", bolttabletest.ErrCrash, 1}, {"after its retries", errors.New("no space left on device"), 4}} {
		t.Run(c.name, func(t *testing.T) {
			s, _, pages := faultSchema(t, false)
			path := newStore(t)
			var deletions atomic.Int32
			o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(step bolttabletest.UpgradeStep) error {
				if step.Kind == bolttabletest.StepRetiredChunk {
					deletions.Add(1)
					return c.fault
				}
				return nil
			}})
			o.Logger = slog.New(slog.DiscardHandler)
			bubble(t, func(t *testing.T) {
				db, err := bolttable.Open(t.Context(), path, s, o)
				if err != nil {
					t.Fatal(err)
				}
				closeAtEnd(t, db)
				for i := range 2 {
					if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: i}) }); err != nil {
						t.Fatal(err)
					}
					if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
						if err := bind(tx, time.Now()); err != nil {
							return err
						}
						if err := tx.Clear(pages); err != nil {
							return err
						}
						return ackAll(tx)
					}); err != nil {
						t.Fatalf("clear %d with the first clear's retired bucket standing: %v", i+1, err)
					}
					if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, c.fault) {
						t.Fatalf("the deletion after clear %d stopped with %v, want %v, which keeps the retired area", i+1, err, c.fault)
					}
				}
				if err := db.Close(closeContext(t)); err != nil {
					t.Fatal(err)
				}
			})
			if n := deletions.Load(); n != c.txs {
				t.Errorf("the deletion began %d transactions over two clears, want %d: a later clear does not restart a deletion that stopped for good", n, c.txs)
			}
			readEngine(t, path, func(tx *bbolt.Tx) error {
				lib := tx.Bucket(bolttable.LibraryBucket)
				if a := lib.Get([]byte("attempts")); binary.BigEndian.Uint64(a) != 2 {
					t.Errorf("the attempts record = %x, want 2: one attempt per clear", a)
				}
				for _, a := range []uint64{1, 2} {
					if lib.Bucket([]byte("retired")).Bucket(binary.BigEndian.AppendUint64(nil, a)) == nil {
						t.Errorf("the retired area holds no bucket for attempt %d", a)
					}
				}
				return nil
			})
			db, err := bolttable.Open(t.Context(), path, s, storeOptions())
			if err != nil {
				t.Fatal(err)
			}
			closeAtEnd(t, db)
			if err := join(t, "the reopen's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
				t.Fatal(err)
			}
			closeDB(t, db)
			if n, b := retiredKeys(t, path); n != 0 || b {
				t.Errorf("after the reopen's deletion: %d retired keys, buckets %v, want none: both clears' buckets go", n, b)
			}
		})
	}
}

// TestTxClearDuringTheDeletionsLastWalk commits a clear as the running
// deletion is about to stop: the deletion walks retired/ again, so the
// clear's bucket goes in the same run.
func TestTxClearDuringTheDeletionsLastWalk(t *testing.T) {
	s, _, pages := faultSchema(t, false)
	path := newStore(t)
	stopping, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	var once sync.Once
	restoreWorkerHook(t, bolttable.SetRetiredStopHook(func(err error) {
		if err == nil {
			once.Do(func() { close(stopping); <-proceed })
		}
	}))
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	clearTable := func(n int) {
		t.Helper()
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: n}) }); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(pages); err != nil {
				return err
			}
			return ackAll(tx)
		}); err != nil {
			t.Fatalf("clear %d: %v", n, err)
		}
	}
	clearTable(1)
	await(t, stopping, "the first deletion's stop")
	clearTable(2)
	release()
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	if n, b := retiredKeys(t, path); n != 0 || b {
		t.Errorf("after the deletion: %d retired keys, buckets %v, want none: the clear during its last walk made it walk again", n, b)
	}
}

func TestTxClearBeforeTheDeletionRecordsItsLastWalk(t *testing.T) {
	s, _, pages := faultSchema(t, false)
	path := newStore(t)
	walked, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	var once sync.Once
	// The hook runs once the deletion's transaction released the writer,
	// before the worker records what it left.
	restoreWorkerHook(t, bolttable.SetRetiredTxHook(func(int) { once.Do(func() { close(walked); <-proceed }) }))
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	// Bounded, so a hook that ran under the writer fails the test.
	ctx, cancel := context.WithTimeout(t.Context(), waitLimit())
	defer cancel()
	clearTable := func(n int) {
		t.Helper()
		if err := db.Update(ctx, func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: n}) }); err != nil {
			t.Fatal(err)
		}
		if err := db.Update(ctx, func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			if err := tx.Clear(pages); err != nil {
				return err
			}
			return ackAll(tx)
		}); err != nil {
			t.Fatalf("clear %d: %v", n, err)
		}
	}
	clearTable(1)
	await(t, walked, "the first deletion's last walk")
	clearTable(2)
	release()
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	if n, b := retiredKeys(t, path); n != 0 || b {
		t.Errorf("after the deletion: %d retired keys, buckets %v, want none: a clear committed before the worker recorded its last walk made it walk again", n, b)
	}
}

func TestTxClearDuringTheDeletionsLastLine(t *testing.T) {
	s, _, pages := faultSchema(t, false)
	path := newStore(t)
	var txs atomic.Int32
	restoreWorkerHook(t, bolttable.SetRetiredTxHook(func(int) { txs.Add(1) }))
	bubble(t, func(t *testing.T) {
		// The handler's channels are the bubble's, so a Handle waiting on
		// release is durably blocked.
		h := &blockingLog{recorder: &recorder{}, name: "bolttable.retired.deleted", entered: make(chan struct{}), release: make(chan struct{})}
		release := sync.OnceFunc(func() { close(h.release) })
		defer release()
		o := storeOptions()
		o.Logger = slog.New(h)
		db, err := bolttable.Open(t.Context(), path, s, o)
		if err != nil {
			t.Fatal(err)
		}
		closeAtEnd(t, db)
		// Bounded, so a line logged under the writer fails the test rather
		// than deadlocking the bubble.
		ctx, cancel := context.WithTimeout(t.Context(), waitLimit())
		defer cancel()
		clearTable := func(n int) {
			t.Helper()
			if err := db.Update(ctx, func(tx *bolttable.Tx) error { return pages.Put(tx, "a", &row{N: n}) }); err != nil {
				t.Fatal(err)
			}
			if err := db.Update(ctx, func(tx *bolttable.Tx) error {
				if err := bind(tx, time.Now()); err != nil {
					return err
				}
				if err := tx.Clear(pages); err != nil {
					return err
				}
				return ackAll(tx)
			}); err != nil {
				t.Fatalf("clear %d: %v", n, err)
			}
		}
		clearTable(1)
		await(t, h.entered, "the first deletion's last line")
		clearTable(2)
		synctest.Wait()
		if n := txs.Load(); n != 1 {
			t.Errorf("the deletion ran %d transactions while its last line was held, want 1: one worker at a time, the slot kept through that line", n)
		}
		release()
		synctest.Wait()
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
	})
	if n, b := retiredKeys(t, path); n != 0 || b {
		t.Errorf("after the deletion: %d retired keys, buckets %v, want none: the clear during the last line starts a worker once that line ends", n, b)
	}
	if n := txs.Load(); n != 2 {
		t.Errorf("the deletion ran %d transactions, want 2: one per clear", n)
	}
}
