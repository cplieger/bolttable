package bolttable_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
)

// manyRows is n rows keyed 1 to n, each {"n":k}.
func manyRows(n int) map[uint64]string {
	rows := make(map[uint64]string, n)
	for k := 1; k <= n; k++ {
		rows[uint64(k)] = `{"n":` + strconv.Itoa(k) + `}`
	}
	return rows
}

// openWith opens path under c with Build build and o's other fields,
// closed when the test ends.
func openWith(t *testing.T, path string, c contract, build string, o bolttable.Options) (*bolttable.DB, error) {
	t.Helper()
	o.Name, o.Build = "app", build
	db, err := bolttable.Open(t.Context(), path, c.schema(t), o)
	if db != nil {
		t.Cleanup(func() { _ = db.Close(closeContext(t)) })
	}
	return db, err
}

// retiredKeys counts the keys stored anywhere under the closed store's
// retired area, and reports whether the area holds any bucket.
func retiredKeys(t *testing.T, path string) (keys int, buckets bool) {
	t.Helper()
	readEngine(t, path, func(tx *bbolt.Tx) error {
		r := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("retired"))
		if r == nil {
			return nil
		}
		var walk func(b *bbolt.Bucket) error
		walk = func(b *bbolt.Bucket) error {
			return b.ForEach(func(k, v []byte) error {
				if v != nil {
					keys++
					return nil
				}
				buckets = true
				return walk(b.Bucket(k))
			})
		}
		return walk(r)
	})
	return keys, buckets
}

// libraryKeys answers whether the closed store's library bucket holds
// each of names, as a key or a bucket.
func libraryKeys(t *testing.T, path string, names ...string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	readEngine(t, path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		for _, n := range names {
			out[n] = lib.Get([]byte(n)) != nil || lib.Bucket([]byte(n)) != nil
		}
		return nil
	})
	return out
}

// copyNumbers lists the numbers of the copies the opens of path took,
// newest first.
func copyNumbers(t *testing.T, path string) []int {
	t.Helper()
	copies, err := bolttable.Copies(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []int
	for _, c := range copies {
		if c.Generation != "" {
			t.Errorf("copy %s is an install's copy", c.Path)
		}
		out = append(out, c.N)
	}
	return out
}

// clearWith opens path under cl's app.t revised to rev, with Reset keep,
// after writing rows into app.t, and answers the open's report.
func clearWith(t *testing.T, path string, cl contract, rev string, keep int) bolttable.UpgradeReport {
	t.Helper()
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`})
	db, err := openWith(t, path, revised(cl, "app.t", rev), "build-"+rev, bolttable.Options{Reset: bolttable.ResetPolicy{Keep: keep}})
	if err != nil {
		t.Fatalf("the clear under revision %s: %v", rev, err)
	}
	report := db.UpgradeReport()
	closeDB(t, db)
	return report
}

func TestCopyOnlyWhenRowsLeave(t *testing.T) {
	t.Run("an open that clears nothing takes no copy", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		db, err := openWith(t, path, cl.with("app.t", func(d *ctable) { d.name = "renamed" }), "build-b", bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if c := db.UpgradeReport().Copy; c != "" {
			t.Errorf("UpgradeReport.Copy = %q, want none", c)
		}
		closeDB(t, db)
		if n := copyNumbers(t, path); len(n) != 0 {
			t.Errorf("copies %v, want none", n)
		}
	})
	t.Run("a clear takes one copy of the live tables", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		report := clearWith(t, path, cl, "b", 0)
		copies, err := bolttable.Copies(path)
		if err != nil || len(copies) != 1 || copies[0].N != 1 || copies[0].Path != report.Copy {
			t.Fatalf("Copies = %+v (%v), want old-1 at UpgradeReport.Copy %q", copies, err, report.Copy)
		}
		if filepath.Base(report.Copy) != "old-1" || filepath.Base(filepath.Dir(report.Copy)) != "copies" {
			t.Errorf("UpgradeReport.Copy = %q, want <private>/copies/old-1", report.Copy)
		}
		e, err := bbolt.Open(report.Copy, 0o600, &bbolt.Options{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = e.Close() }()
		if err := e.View(func(tx *bbolt.Tx) error {
			if n := tx.Bucket([]byte("app")).Bucket([]byte("app.t")).Bucket([]byte("r")).Stats().KeyN; n != 2 {
				t.Errorf("the copy holds %d of the cleared table's rows, want 2", n)
			}
			lib := tx.Bucket(bolttable.LibraryBucket)
			for _, n := range []string{"staging", "retired", "attempt"} {
				if lib.Get([]byte(n)) != nil || lib.Bucket([]byte(n)) != nil {
					t.Errorf("the copy holds the library's %s", n)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("pruning keeps the Keep highest numbers across opens", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		for _, step := range []struct {
			rev  string
			keep int
			want []int
		}{{"b", 0, []int{1}}, {"c", 2, []int{2, 1}}, {"d", 2, []int{3, 2}}, {"e", 0, []int{4}}} {
			clearWith(t, path, cl, step.rev, step.keep)
			if got := copyNumbers(t, path); !slices.Equal(got, step.want) {
				t.Errorf("after the clear under %s with Keep %d: copies %v, want %v", step.rev, step.keep, got, step.want)
			}
		}
	})
	t.Run("pruning counts both kinds of copy", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		plant(t, copiesOf(path), "old-1")
		plant(t, copiesOf(path), "old-2-"+gen)
		clearWith(t, path, cl, "b", 2)
		copies, err := bolttable.Copies(path)
		var got []string
		for _, c := range copies {
			got = append(got, filepath.Base(c.Path))
		}
		if want := []string{"old-3", "old-2-" + gen}; err != nil || !slices.Equal(got, want) {
			t.Errorf("Copies = %v (%v), want %v: Keep 2 keeps the two highest numbers of either kind", got, err, want)
		}
	})
	t.Run("a file planted at the copy's name refuses the open", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		before := rowsBytes(t, path, "app", "app.t")
		planted := []byte("not a copy")
		var at string
		restore := bolttable.SetUpgradeCopyHook(func(name string) {
			at = name
			if err := os.WriteFile(name, planted, 0o600); err != nil {
				t.Error(err)
			}
		})
		_, err := openWith(t, path, revised(cl, "app.t", "b"), "build-b", bolttable.Options{})
		restore()
		var fe *bolttable.FileError
		if !errors.As(err, &fe) || !errors.Is(err, fs.ErrExist) {
			t.Fatalf("Open = %v, want a *FileError wrapping fs.ErrExist", err)
		}
		if got, rerr := os.ReadFile(at); rerr != nil || string(got) != string(planted) {
			t.Errorf("the planted file at %q reads %q (%v), want it untouched", at, got, rerr)
		}
		if got := rowsBytes(t, path, "app", "app.t"); !slices.Equal(got, before) {
			t.Errorf("app.t's rows changed: %v, want %v", got, before)
		}
		if lib := libraryKeys(t, path, "attempt", "staging", "journal"); lib["attempt"] || lib["staging"] || lib["journal"] {
			t.Errorf("the refused open left %v in the library bucket", lib)
		}
	})
}

func TestPreflightRefuses(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(100))
	before := rowsBytes(t, path, "app", "app.t")
	restore := bolttable.SetFreeSpace(func(string) (int64, error) { return 1, nil })
	_, err := openWith(t, path, revised(cl, "app.t", "b"), "build-b", bolttable.Options{})
	restore()
	var se *bolttable.SpaceError
	if !errors.Is(err, bolttable.ErrUpgrade) || !errors.Is(err, bolttable.ErrNoSpace) || !errors.As(err, &se) {
		t.Fatalf("Open with 1 byte free = %v, want a *SpaceError matching ErrUpgrade and ErrNoSpace", err)
	}
	if se.Op != "upgrade" || se.Free != 1 || se.Need <= se.Free {
		t.Errorf("the *SpaceError has Op %q, Need %d, Free %d, want upgrade with Need above Free 1", se.Op, se.Need, se.Free)
	}
	if got := rowsBytes(t, path, "app", "app.t"); !slices.Equal(got, before) {
		t.Error("the refused open changed app.t's rows")
	}
	if lib := libraryKeys(t, path, "attempt", "staging", "journal"); lib["attempt"] || lib["staging"] || lib["journal"] {
		t.Errorf("the refused open left %v in the library bucket", lib)
	}
	clearsOne("app.t", bolttable.ClearCodec)(t, path, revised(cl, "app.t", "b"), "build-b")
}

func TestUpgradeCopyUnderDeadline(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(50_000))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := bolttable.Open(ctx, path, revised(cl, "app.t", "b").schema(t), bolttable.Options{Name: "app", Build: "build-b"})
	if err != nil {
		t.Fatalf("the clear over 50,000 rows under a 30 s deadline: %v", err)
	}
	defer closeDB(t, db)
	if db.UpgradeReport().Copy == "" {
		t.Error("the open published no copy")
	}
}

func TestMoveBucketRules(t *testing.T) {
	path := createContract(t, storedPair())
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		from, err := lib.CreateBucket([]byte("from"))
		if err != nil {
			return err
		}
		if _, err := lib.CreateBucket([]byte("to")); err != nil {
			return err
		}
		nested, err := from.CreateBucket([]byte("nested"))
		if err != nil {
			return err
		}
		inner, err := nested.CreateBucket([]byte("inner"))
		if err != nil {
			return err
		}
		for i := range 2000 {
			if err := inner.Put([]byte(strconv.Itoa(i)), make([]byte, 64)); err != nil {
				return err
			}
		}
		if err := nested.SetSequence(7); err != nil {
			return err
		}
		inline, err := from.CreateBucket([]byte("inline"))
		if err != nil {
			return err
		}
		if err := inline.Put([]byte("k"), []byte("v")); err != nil {
			return err
		}
		return inline.SetSequence(9)
	})
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		for _, name := range []string{"nested", "inline"} {
			if err := bolttable.MoveBucket(tx, [][]byte{[]byte("from")}, [][]byte{[]byte("to")}, []byte(name)); err != nil {
				t.Errorf("MoveBucket(%s): %v", name, err)
			}
		}
		return nil
	})
	readEngine(t, path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		if lib.Bucket([]byte("from")).Bucket([]byte("nested")) != nil || lib.Bucket([]byte("from")).Bucket([]byte("inline")) != nil {
			t.Error("a moved bucket is still under its old parent")
		}
		to := lib.Bucket([]byte("to"))
		nested, inline := to.Bucket([]byte("nested")), to.Bucket([]byte("inline"))
		if nested == nil || nested.Sequence() != 7 || nested.Bucket([]byte("inner")).Stats().KeyN != 2000 {
			t.Error("the nested bucket did not move with its keys and sequence")
		}
		if inline == nil || inline.Sequence() != 9 || string(inline.Get([]byte("k"))) != "v" {
			t.Error("the inline bucket did not move with its key and sequence")
		}
		return nil
	})
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		if _, err := lib.Bucket([]byte("from")).CreateBucket([]byte("nested")); err != nil {
			return err
		}
		if err := bolttable.MoveBucket(tx, [][]byte{[]byte("from")}, [][]byte{[]byte("to")}, []byte("nested")); !errors.Is(err, bolttable.ErrInternal) || errors.Is(err, berrors.ErrBucketExists) {
			t.Errorf("a move onto an occupied name = %v, want ErrInternal with no engine error in its chain", err)
		}
		return nil
	})
}

func TestMoveBucketDropsEarlierWrites(t *testing.T) {
	t.Run("raw bbolt", func(t *testing.T) {
		e, err := bbolt.Open(filepath.Join(t.TempDir(), "raw.db"), 0o600, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = e.Close() }()
		if err := e.Update(func(tx *bbolt.Tx) error {
			a, err := tx.CreateBucket([]byte("a"))
			if err == nil {
				_, err = a.CreateBucket([]byte("child"))
			}
			if err == nil {
				_, err = tx.CreateBucket([]byte("b"))
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := e.Update(func(tx *bbolt.Tx) error {
			if err := tx.Bucket([]byte("a")).Bucket([]byte("child")).Put([]byte("k"), []byte("v")); err != nil {
				return err
			}
			return tx.Bucket([]byte("a")).MoveBucket([]byte("child"), tx.Bucket([]byte("b")))
		}); err != nil {
			t.Fatal(err)
		}
		if err := e.View(func(tx *bbolt.Tx) error {
			if v := tx.Bucket([]byte("b")).Bucket([]byte("child")).Get([]byte("k")); v != nil {
				t.Errorf("the key put before the move reads %q: bbolt no longer drops it, so the commit point's order rule can be revisited", v)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("the commit point keeps every write", func(t *testing.T) {
		cl := clearable().declaring(uniqueByN("i1"))
		path := createContract(t, cl)
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			return tx.Bucket([]byte("app")).Bucket([]byte("app.t")).Bucket([]byte("r")).SetSequence(40)
		})
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		build := revised(cl, "app.t", "b")
		entries, _ := openPending(t, path, build, "build-b")
		if len(entries) != 1 || entries[0].Table != "app.t" {
			t.Fatalf("PendingResets = %+v, want app.t's entry", entries)
		}
		readEngine(t, path, func(tx *bbolt.Tx) error {
			tb := tx.Bucket([]byte("app")).Bucket([]byte("app.t"))
			if tb.Bucket([]byte("r")) == nil || tb.Bucket([]byte("r")).Sequence() < 40 {
				t.Error("the cleared table's new rows bucket lost the old sequence")
			}
			if tb.Bucket([]byte("i:by_n")) == nil {
				t.Error("the cleared table's unique index bucket is missing")
			}
			return nil
		})
		opensUnder(t, path, build, "build-c")
	})
}

func TestCommitPointScalesWithBuckets(t *testing.T) {
	pages := func(rows int) int {
		cl := clearable()
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(rows))
		var stats []bbolt.TxStats
		restore := bolttable.SetCommitPointStatsHook(func(s bbolt.TxStats) { stats = append(stats, s) })
		defer restore()
		clearsOne("app.t", bolttable.ClearCodec)(t, path, revised(cl, "app.t", "b"), "build-b")
		if len(stats) != 1 {
			t.Fatalf("%d commit points recorded, want 1", len(stats))
		}
		return int(stats[0].GetWrite())
	}
	small, large := pages(2_000), pages(200_000)
	if large > small+8 {
		t.Errorf("the commit point clearing 200,000 rows wrote %d pages, clearing 2,000 wrote %d: want a bound independent of the row count", large, small)
	}
}

// retiredTxs records the retired area's deletion transactions, closes
// first, when set, after the first one, and holds the goroutine there
// until release is closed.
type retiredTxs struct {
	release chan struct{}
	first   chan struct{}
	keys    []int
	held    []time.Duration
	mu      sync.Mutex
	hold    atomic.Bool
}

func (r *retiredTxs) record(keys int, held time.Duration) {
	r.mu.Lock()
	r.keys, r.held = append(r.keys, keys), append(r.held, held)
	first := len(r.keys) == 1
	r.mu.Unlock()
	if first && r.first != nil {
		close(r.first)
	}
	if first && r.hold.Load() {
		<-r.release
	}
}

func (r *retiredTxs) seen() (keys []int, held []time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.keys), slices.Clone(r.held)
}

func TestRetiredDeletionInChunks(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(200_000))
	build := revised(cl, "app.t", "b")
	rec := &retiredTxs{release: make(chan struct{})}
	rec.hold.Store(true)
	restore := bolttable.SetRetiredTxHook(rec.record)
	t.Cleanup(restore)
	db, tables := openUnder(t, path, build, "build-b")
	var wait time.Duration
	done := make(chan error, 1)
	go func() {
		start := time.Now()
		done <- db.Update(t.Context(), func(tx *bolttable.Tx) error {
			wait = time.Since(start)
			return tables["app.t"].Put(tx, 1, &row{N: 1})
		})
	}()
	time.Sleep(10 * time.Millisecond)
	close(rec.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := bolttable.WaitRetiredDeletion(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	keys, held := rec.seen()
	if len(keys) < 200 {
		t.Errorf("the deletion ran %d transactions for 200,000 keys, want at least 200", len(keys))
	}
	for i, k := range keys {
		if k > 1000 {
			t.Errorf("retired transaction %d deleted %d keys, want at most 1,000", i, k)
		}
	}
	if longest := slices.Max(held[1:]); wait >= 2*longest+10*time.Millisecond {
		t.Errorf("a writer started during the deletion waited %v, want under two transactions' time (longest %v) after the deletion's release", wait, longest)
	}
	closeDB(t, db)
	if n, _ := retiredKeys(t, path); n != 0 {
		t.Errorf("%d retired keys left after the deletion finished", n)
	}

	t.Run("a fence stops it and the next open finishes it", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		rec := &retiredTxs{release: make(chan struct{}), first: make(chan struct{})}
		rec.hold.Store(true)
		t.Cleanup(bolttable.SetRetiredTxHook(rec.record))
		f := &metaFault{}
		db, err := openWith(t, path, build, "build-b", bolttabletest.WithFaults(bolttable.Options{}, f.faults()))
		if err != nil {
			t.Fatal(err)
		}
		<-rec.first
		f.armed.Store(true)
		close(rec.release)
		if err := bolttable.WaitRetiredDeletion(t.Context(), db); err == nil {
			t.Error("the fenced deletion answered nil, want it stopped by the fence")
		}
		if keys, _ := rec.seen(); len(keys) != 2 {
			t.Errorf("the deletion ran %d transactions after the fence, want it stopped at the fenced one", len(keys)-2)
		}
		_ = db.Close(closeContext(t))
		left, _ := retiredKeys(t, path)
		if left == 0 {
			t.Fatal("the fence left no retired key")
		}
		restore := bolttable.SetRetiredTxHook(nil)
		defer restore()
		db, _ = openUnder(t, path, build, "build-b")
		if err := bolttable.WaitRetiredDeletion(t.Context(), db); err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		if n, b := retiredKeys(t, path); n != 0 || b {
			t.Errorf("after the next open: %d retired keys, buckets %v, want none", n, b)
		}
	})

	t.Run("Close returns after the current transaction", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		var closed atomic.Bool
		var after atomic.Int32
		rec := &retiredTxs{release: make(chan struct{})}
		rec.hold.Store(true)
		t.Cleanup(bolttable.SetRetiredTxHook(func(keys int, held time.Duration) {
			if closed.Load() {
				after.Add(1)
			}
			rec.record(keys, held)
		}))
		db, err := openWith(t, path, build, "build-b", bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(10 * time.Millisecond)
			close(rec.release)
		}()
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		closed.Store(true)
		time.Sleep(50 * time.Millisecond)
		if n := after.Load(); n != 0 {
			t.Errorf("%d retired transactions ran after Close returned", n)
		}
		if left, _ := retiredKeys(t, path); left == 0 {
			t.Error("Close waited for the whole deletion, want only its current transaction")
		}
	})

	t.Run("Close does not wait out a retry's pause", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		failed := make(chan struct{})
		var once sync.Once
		t.Cleanup(bolttable.SetRetiredTxFault(func() error {
			once.Do(func() { close(failed) })
			return errors.New("no space left on device")
		}))
		db, err := openWith(t, path, build, "build-b", bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		<-failed
		start := time.Now()
		if err := db.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		if took := time.Since(start); took >= 500*time.Millisecond {
			t.Errorf("Close during the deletion's retry pause took %v, want it to end the pause", took)
		}
		if _, ok := errors.AsType[*bolttable.ClosedError](bolttable.WaitRetiredDeletion(t.Context(), db)); !ok {
			t.Error("the deletion stopped by Close did not answer *ClosedError")
		}
		if left, _ := retiredKeys(t, path); left == 0 {
			t.Error("a failing deletion left no retired key")
		}
	})
	t.Run("a drain failing as the deletion stops resumes it", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		stopping, proceed := make(chan struct{}), make(chan struct{})
		var once sync.Once
		t.Cleanup(bolttable.SetRetiredStopHook(func(err error) {
			if _, ok := errors.AsType[*bolttable.ClosedError](err); ok {
				once.Do(func() { close(stopping) })
				<-proceed
			}
		}))
		db, err := openWith(t, path, build, "build-b", bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		inView, leave := make(chan struct{}), make(chan struct{})
		viewDone := make(chan error, 1)
		go func() {
			viewDone <- db.View(t.Context(), func(*bolttable.ReadTx) error {
				close(inView)
				<-leave
				return nil
			})
		}()
		<-inView
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- db.Close(ctx) }()
		<-stopping
		cancel()
		if _, ok := errors.AsType[*bolttable.DrainError](<-closed); !ok {
			t.Fatal("Close with a View in flight did not answer *DrainError")
		}
		close(proceed)
		close(leave)
		if err := <-viewDone; err != nil {
			t.Fatal(err)
		}
		if err := bolttable.WaitRetiredDeletion(t.Context(), db); err != nil {
			t.Fatalf("after the failed drain, the deletion answered %v, want it resumed and finished", err)
		}
		closeDB(t, db)
		if n, b := retiredKeys(t, path); n != 0 || b {
			t.Errorf("after the resumed deletion: %d retired keys, buckets %v, want none", n, b)
		}
	})
}

func TestRetiredDeletionRollbackPanicFencesTheOpen(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(20_000))
	failed := errors.New("the deletion's transaction failed")
	var once sync.Once
	restoreRollback := func() {}
	restoreFault := bolttable.SetRetiredTxFault(func() error {
		once.Do(func() { restoreRollback = bolttable.SetRollbackPanicFirst() })
		return failed
	})
	restore := sync.OnceFunc(func() { restoreFault(); restoreRollback() })
	t.Cleanup(restore)
	db, err := openWith(t, path, revised(cl, "app.t", "b"), "build-b", bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	werr := bolttable.WaitRetiredDeletion(ctx, db)
	if !errors.Is(werr, bolttable.ErrWriteFenced) {
		t.Fatalf("the deletion whose rollback panicked answered %v, want the fence", werr)
	}
	if _, ok := errors.AsType[*bolttable.PanicError](fenceOf(t, db).Cause); !ok {
		t.Errorf("the fence's Cause = %v, want the rollback's *PanicError", fenceOf(t, db).Cause)
	}
	if err := db.Close(closeContext(t)); !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the fence joined with ErrCloseFailed", err)
	}
	restore()
	reopened, err := openWith(t, path, revised(cl, "app.t", "b"), "build-b", bolttable.Options{})
	if err != nil {
		t.Fatalf("an open after the fenced Close = %v, want the lease and the engine lock released", err)
	}
	closeDB(t, reopened)
}

func TestRetiredDeletionResumesOnQuietOpen(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(5_000))
	build := revised(cl, "app.t", "b")
	rec := &retiredTxs{release: make(chan struct{})}
	rec.hold.Store(true)
	restore := bolttable.SetRetiredTxHook(rec.record)
	f := &metaFault{}
	db, err := openWith(t, path, build, "build-b", bolttabletest.WithFaults(bolttable.Options{}, f.faults()))
	if err != nil {
		t.Fatal(err)
	}
	f.armed.Store(true)
	close(rec.release)
	_ = bolttable.WaitRetiredDeletion(t.Context(), db)
	_ = db.Close(closeContext(t))
	restore()
	if left, _ := retiredKeys(t, path); left == 0 {
		t.Fatal("the fence left no retired key")
	}
	pending := len(func() []bolttable.JournalEntry { e, _ := openPending(t, path, build, "build-b"); return e }())
	db, _ = openUnder(t, path, build, "build-b")
	if r := db.UpgradeReport(); r.Attempt != 0 || r.Copy != "" || len(r.Cleared) != 0 {
		t.Errorf("the quiet open's UpgradeReport = %+v, want it to change nothing", r)
	}
	if err := bolttable.WaitRetiredDeletion(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if n := len(pendingOf(t, db)); n != pending {
		t.Errorf("the quiet open left %d pending entries, want %d", n, pending)
	}
	closeDB(t, db)
	if n, b := retiredKeys(t, path); n != 0 || b {
		t.Errorf("after the quiet open: %d retired keys, buckets %v, want none", n, b)
	}
}

// threeTables is storedPair in a clearable namespace with app.v at
// prefix 3, Silent when silent.
func threeTables(silent bool) contract {
	c := clearable()
	c.tables = append(c.tables, ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})
	return c.with("app.v", func(d *ctable) { d.o.Silent = silent })
}

// marksOver opens path under c with Build build and answers the log
// revisions the open added and the head and lastmark it left.
func marksOver(t *testing.T, path string, c contract, build string) (added []uint64, head, lastMark uint64, entries map[uint64][]byte) {
	t.Helper()
	db, _ := openUnder(t, path, c, build)
	head, lastMark, revs := logState(t, db)
	entries = map[uint64][]byte{}
	view(t, db, func(r *bolttable.ReadTx) {
		for _, rev := range revs {
			entries[rev] = bolttable.LogEntry(r, rev)
		}
	})
	closeDB(t, db)
	return revs, head, lastMark, entries
}

// markKind is a mark's kind byte in a stored log entry, the file layout's
// value, so a reorder of the ReservedKind enum cannot move it.
const markKind byte = 1

func TestCommitPointOneMark(t *testing.T) {
	stored := threeTables(true)
	path := createContract(t, stored)
	db, tables := openUnder(t, path, stored, "build-a")
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for _, id := range []string{"app.t", "app.u", "app.v"} {
			if err := tables[id].Put(tx, 1, &row{N: 1}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	head0, _, revs0 := logState(t, db)
	closeDB(t, db)
	build := revised(revised(threeTables(false), "app.t", "b"), "app.u", "b")
	revs, head, lastMark, entries := marksOver(t, path, build, "build-b")
	if head != head0+1 || lastMark != head || len(revs) != len(revs0)+1 {
		t.Fatalf("the open moved the head from %d to %d with lastmark %d and %d entries added, want one mark at %d", head0, head, lastMark, len(revs)-len(revs0), head0+1)
	}
	if e := entries[head]; len(e) == 0 || e[0] != markKind {
		t.Errorf("the entry at %d is %x, want a kind-1 reserved mark", head, e)
	}
	db, _ = openUnder(t, path, build, "build-b")
	wantFull(t, "Since from below the mark", since(t, db, head0, 10))
	wantFull(t, "Since from below the mark, the mark beyond the first page", since(t, db, head0-1, 1))
	wantPage(t, "Since from the mark", since(t, db, head, 10), []uint64{}, false)
}

func TestLibraryStepsRecordOneMark(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stored contract
		build  contract
		marks  int
	}{
		{"an open that clears two tables", clearable(), revised(revised(clearable(), "app.t", "b"), "app.u", "b"), 1},
		{"Silent turned off", threeTables(true), threeTables(false), 1},
		{"a rename", clearable(), clearable().with("app.t", func(d *ctable) { d.name = "renamed" }), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := createContract(t, tc.stored)
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
			db, _ := openUnder(t, path, tc.stored, "build-a")
			head0, mark0, _ := logState(t, db)
			closeDB(t, db)
			_, head, lastMark, entries := marksOver(t, path, tc.build, "build-b")
			if tc.marks == 0 {
				if head != head0 || lastMark != mark0 {
					t.Errorf("the head moved from (%d, %d) to (%d, %d), want no entry", head0, mark0, head, lastMark)
				}
				return
			}
			if head != head0+1 || lastMark != head {
				t.Fatalf("the head moved from %d to (%d, %d), want (D, D) at D = %d", head0, head, lastMark, head0+1)
			}
			if e := entries[head]; len(e) != 1 || e[0] != markKind {
				t.Errorf("the entry at %d is %x, want kind 1 and no subject", head, e)
			}
		})
	}
	t.Run("an Update that calls Tx.Clear, then writes a row", func(t *testing.T) {
		path := createContract(t, clearable())
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		db, tables := openUnder(t, path, clearable(), "build-a")
		head0, _, _ := logState(t, db)
		if err := clearIn(t, db, tables["app.t"], func(tx *bolttable.Tx) error {
			if err := ackAll(tx); err != nil {
				return err
			}
			return tables["app.t"].Put(tx, 2, &row{N: 2})
		}); err != nil {
			t.Fatalf("the clearing Update: %v", err)
		}
		head, lastMark, _ := logState(t, db)
		var mark, change []byte
		view(t, db, func(r *bolttable.ReadTx) {
			mark, change = bolttable.LogEntry(r, head0+1), bolttable.LogEntry(r, head0+2)
		})
		if head != head0+2 || lastMark != head0+1 {
			t.Fatalf("the Update moved the head from %d to (%d, %d), want (%d, %d)", head0, head, lastMark, head0+2, head0+1)
		}
		if len(mark) != 1 || mark[0] != markKind {
			t.Errorf("the entry at the first revision %d is %x, want kind 1 and no subject", head0+1, mark)
		}
		if len(change) == 0 || change[0] != 0 {
			t.Errorf("the entry at the next revision %d is %x, want the row's kind-0 subject", head0+2, change)
		}
	})
}

func TestUpgradeReport(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	db, err := openWith(t, path, revised(cl, "app.t", "b"), "build-b", bolttable.Options{})
	if err != nil {
		t.Fatalf("the clear: %v", err)
	}
	report, pending := db.UpgradeReport(), pendingOf(t, db)
	closeDB(t, db)
	db, _ = openUnder(t, path, revised(cl, "app.t", "b"), "build-b")
	quiet := db.UpgradeReport()
	closeDB(t, db)
	copies, err := bolttable.Copies(path)
	if err != nil || len(copies) != 1 {
		t.Fatalf("Copies = %+v (%v), want one", copies, err)
	}
	if report.Attempt != 1 {
		t.Errorf("Attempt = %d, want 1, the file's first", report.Attempt)
	}
	if report.Copy != copies[0].Path {
		t.Errorf("Copy = %q, want %q", report.Copy, copies[0].Path)
	}
	if len(report.Cleared) != 1 || len(pending) != 1 || report.Cleared[0].Table != "app.t" || report.Cleared[0].Reason != bolttable.ClearCodec ||
		report.Cleared[0].Generation != pending[0].Generation || len(report.Cleared[0].Findings) == 0 {
		t.Errorf("Cleared = %+v, want app.t's codec entry with its findings, as the open's PendingResets holds it (%+v)", report.Cleared, pending)
	}
	if quiet.Attempt != 0 || quiet.Copy != "" || quiet.Cleared != nil {
		t.Errorf("a quiet open's report = %+v, want Attempt 0, no Copy, no Cleared", quiet)
	}
	if next := clearWith(t, path, revised(cl, "app.t", "b"), "c", 0); next.Attempt != 2 {
		t.Errorf("the next clear's Attempt = %d, want 2", next.Attempt)
	}
}
