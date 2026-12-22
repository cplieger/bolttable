package bolttable_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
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

// openWith sets o.Name to app; the DB closes when the test ends.
func openWith(t *testing.T, path string, c contract, o bolttable.Options) (*bolttable.DB, error) {
	t.Helper()
	o.Name = "app"
	db, err := bolttable.Open(t.Context(), path, c.schema(t), o)
	if db != nil {
		closeAtEnd(t, db)
	}
	return db, err
}

// retiredFault returns o with Faults.Upgrade running f at each
// transaction of the retired area's deletion.
func retiredFault(o bolttable.Options, f func() error) bolttable.Options {
	return bolttabletest.WithFaults(o, bolttabletest.Faults{Upgrade: func(step bolttabletest.UpgradeStep) error {
		if step.Kind == bolttabletest.StepRetiredChunk {
			return f()
		}
		return nil
	}})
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

// tableKeys counts the keys stored anywhere under table id of namespace ns
// in the closed store.
func tableKeys(t *testing.T, path, ns, id string) (keys int) {
	t.Helper()
	readEngine(t, path, func(tx *bbolt.Tx) error {
		var walk func(b *bbolt.Bucket) error
		walk = func(b *bbolt.Bucket) error {
			return b.ForEach(func(k, v []byte) error {
				if v != nil {
					keys++
					return nil
				}
				return walk(b.Bucket(k))
			})
		}
		return walk(tx.Bucket([]byte(ns)).Bucket([]byte(id)))
	})
	return keys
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
	copies, err := bolttable.Copies(path, nil)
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
	db, err := openWith(t, path, revised(cl, "app.t", rev), bolttable.Options{Reset: bolttable.ResetPolicy{Keep: keep}})
	if err != nil {
		t.Fatalf("the clear under revision %s: %v", rev, err)
	}
	report := db.UpgradeReport()
	closeDB(t, db)
	return report
}

func TestCopyOnlyWhenRowsLeave(t *testing.T) {
	t.Run("a rebuild-only upgrade takes no copy", func(t *testing.T) {
		var stored, built rebuildSide
		path := createContract(t, stored.declaring(storedPair(), "i1", "", 1, nil))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`})
		db, err := openWith(t, path, built.declaring(storedPair(), "i2", "", 2, nil), bolttable.Options{})
		db = wantStore(t, db, err)
		report := db.UpgradeReport()
		view(t, db, func(r *bolttable.ReadTx) {
			if keys := indexKeys(t, r, built.ix); !slices.Equal(keys, []string{"2", "4"}) {
				t.Errorf("by_m holds %v after its rebuild, want [2 4]", keys)
			}
		})
		closeDB(t, db)
		if report.Copy != "" || report.Attempt == 0 {
			t.Errorf("UpgradeReport has Copy %q and Attempt %d, want no copy beside the rebuild's attempt", report.Copy, report.Attempt)
		}
		if n := copyNumbers(t, path); len(n) != 0 {
			t.Errorf("copies %v, want none", n)
		}
	})
	t.Run("a clear takes one copy of the live tables", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		report := clearWith(t, path, cl, "b", 0)
		copies, err := bolttable.Copies(path, nil)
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
		copies, err := bolttable.Copies(path, nil)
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
		t.Cleanup(restore)
		db, err := openWith(t, path, revised(cl, "app.t", "b"), bolttable.Options{})
		closeIfOpen(t, db)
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

// freeAnswering answers Faults whose Free records each directory it is
// asked for in asked and answers first, then each of more in turn, the
// last from then on.
func freeAnswering(asked *[]string, first int64, more ...int64) bolttabletest.Faults {
	answers := append([]int64{first}, more...)
	calls := 0
	return bolttabletest.Faults{Free: func(dir string) (int64, error) {
		*asked = append(*asked, dir)
		n := answers[min(calls, len(answers)-1)]
		calls++
		return n, nil
	}}
}

func TestPreflightRefuses(t *testing.T) {
	t.Run("a clear's copy below its need", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(100))
		before := fileBytes(t, path)
		var asked []string
		db, err := openWith(t, path, revised(cl, "app.t", "b"), bolttabletest.WithFaults(bolttable.Options{}, freeAnswering(&asked, 1)))
		se, isSpace := errors.AsType[*bolttable.SpaceError](err)
		openRefused(t, db, err, isSpace && errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrNoSpace), "a *SpaceError matching ErrUpgrade and ErrNoSpace")
		if !isSpace {
			t.FailNow()
		}
		if se.Op != "upgrade" || se.Free != 1 || se.Need <= se.Free || se.Err != nil {
			t.Errorf("the *SpaceError has Op %q, Need %d, Free %d, Err %v, want upgrade with Need above Free 1 and no Err", se.Op, se.Need, se.Free, se.Err)
		}
		if !slices.Equal(asked, []string{workOf(path)}) {
			t.Errorf("Faults.Free was asked for %v, want work/ once", asked)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the refused open changed the file")
		}
		asked = nil
		db, err = openWith(t, path, revised(cl, "app.t", "b"), bolttabletest.WithFaults(bolttable.Options{}, freeAnswering(&asked, se.Need)))
		db = wantStore(t, db, err)
		report := db.UpgradeReport()
		closeDB(t, db)
		if report.Copy == "" || len(report.Cleared) != 1 || report.Cleared[0].Table != "app.t" {
			t.Errorf("UpgradeReport has Copy %q and Cleared %+v, want the copy and app.t's clear", report.Copy, report.Cleared)
		}
		if !slices.Equal(asked, []string{workOf(path)}) {
			t.Errorf("Faults.Free was asked for %v, want work/ once", asked)
		}
	})
	t.Run("a copy write out of space reads Faults.Free again", func(t *testing.T) {
		cl := clearable()
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(100))
		before := fileBytes(t, path)
		t.Cleanup(bolttable.SetCopyCommitHook(func(int) error { return syscall.ENOSPC }))
		var asked []string
		db, err := openWith(t, path, revised(cl, "app.t", "b"), bolttabletest.WithFaults(bolttable.Options{}, freeAnswering(&asked, 1<<40, 7)))
		se, isSpace := errors.AsType[*bolttable.SpaceError](err)
		openRefused(t, db, err, isSpace && errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, syscall.ENOSPC), "a *SpaceError wrapping ENOSPC under ErrUpgrade")
		if !isSpace {
			t.FailNow()
		}
		if se.Op != "upgrade" || se.Free != 7 || se.Need <= 0 || !errors.Is(se.Err, syscall.ENOSPC) {
			t.Errorf("the *SpaceError has Op %q, Need %d, Free %d, Err %v, want upgrade, Free 7 read again and Err ENOSPC", se.Op, se.Need, se.Free, se.Err)
		}
		if w := workOf(path); !slices.Equal(asked, []string{w, w}) {
			t.Errorf("Faults.Free was asked for %v, want work/ before the copy and after its failed write", asked)
		}
		if !bytes.Equal(fileBytes(t, path), before) {
			t.Error("the refused open changed the file")
		}
	})
	want := upgradedTree(t)
	t.Run("a clear beside staging", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		var asked []string
		db, err := openBuilt(t, path, freeAnswering(&asked, 1))
		se, isSpace := errors.AsType[*bolttable.SpaceError](err)
		openRefused(t, db, err, isSpace && errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrNoSpace), "a *SpaceError matching ErrUpgrade and ErrNoSpace")
		if isSpace && (se.Op != "upgrade" || se.Free != 1 || se.Need <= se.Free) {
			t.Errorf("the *SpaceError has Op %q, Need %d, Free %d, want upgrade with Need above Free 1", se.Op, se.Need, se.Free)
		}
		if !slices.Equal(asked, []string{workOf(path)}) {
			t.Errorf("Faults.Free was asked for %v, want work/ once", asked)
		}
		sameLive(t, path, "after the refused copy", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
			t.Errorf("the refused open left %v, want its attempt retired", left)
		}
		if got := retiredStaged(t, path); !maps.Equal(got, map[uint64]int{1: stagedRows}) {
			t.Errorf("the retired area holds %v staged entries by attempt, want attempt 1's %d", got, stagedRows)
		}
		finish(t, path)
		sameLive(t, path, "after the finishing open", want)
	})
	t.Run("a staging chunk out of space", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: at(bolttabletest.StepChunk, 2, syscall.ENOSPC)})
		openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, syscall.ENOSPC), "ErrUpgrade over ENOSPC")
		sameLive(t, path, "after the refused chunk", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
			t.Errorf("the refused open left %v, want its attempt retired", left)
		}
		if got := retiredStaged(t, path); !maps.Equal(got, map[uint64]int{1: 10_000}) {
			t.Errorf("the retired area holds %v staged entries by attempt, want the first chunk's 10,000 under attempt 1", got)
		}
		finish(t, path)
		sameLive(t, path, "after the finishing open", want)
	})
}

func TestUpgradeCopyUnderDeadline(t *testing.T) {
	var stored, built rebuildSide
	path := createContract(t, stored.declaring(clearable(), "i1", "", 1, nil))
	putRows(t, path, "app", "app.t", manyRows(50_000))
	putRows(t, path, "app", "app.u", manyRows(10))
	s := built.declaring(revised(clearable(), "app.u", "b"), "i2", "", 2, nil).schema(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db, err := bolttable.Open(ctx, path, s, bolttable.Options{Name: "app"})
	closeAtEnd(t, wantStore(t, db, err))
	report := db.UpgradeReport()
	view(t, db, func(r *bolttable.ReadTx) {
		if n := len(indexKeys(t, r, built.ix)); n != 50_000 {
			t.Errorf("by_m holds %d entries after its rebuild, want 50000", n)
		}
	})
	closeDB(t, db)
	if report.Copy == "" || len(report.Cleared) != 1 || report.Cleared[0].Table != "app.u" {
		t.Errorf("UpgradeReport has Copy %q and Cleared %+v, want the copy and app.u's clear", report.Copy, report.Cleared)
	}
	if copies, err := bolttable.Copies(path, nil); err != nil || len(copies) != 1 || copies[0].Path != report.Copy {
		t.Errorf("Copies = %+v (%v), want the one copy at UpgradeReport.Copy %q", copies, err, report.Copy)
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
		entries, _ := openPending(t, path, build)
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
		opensUnder(t, path, build)
	})
	t.Run("the commit point's writes survive the clear, replacement and drop it moves under one attempt", func(t *testing.T) {
		var stored, built rebuildSide
		withX := stored.declaring(clearable(), "i1", "c1", 1, nil)
		inner := withX.structures
		withX.structures = func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			inner(t, tables)
			declareIndex(t, tables["app.t"], "by_x", "x1", false)
		}
		path := createContract(t, withX)
		putRows(t, path, "app", "app.t", manyRows(3))
		putRows(t, path, "app", "app.u", manyRows(2))
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			tb := tx.Bucket([]byte("app")).Bucket([]byte("app.t"))
			if err := tb.Bucket([]byte("i:by_m")).Put([]byte("old"), nil); err != nil {
				return err
			}
			return tb.Bucket([]byte("i:by_x")).Put([]byte("x"), nil)
		})
		openKeepingRetired(t, path, built.declaring(revised(clearable(), "app.u", "b"), "i2", "c2", 2, nil), func(r *bolttable.ReadTx) {
			if keys := indexKeys(t, r, built.ix); !slices.Equal(keys, []string{"2", "4", "6"}) {
				t.Errorf("the replaced index holds %v, want [2 4 6]", keys)
			}
			if total, err := built.count.Total(r); err != nil || total != 12 {
				t.Errorf("Total = %d, %v, want 12", total, err)
			}
		})
		if got := retiredAttempts(t, path); !maps.EqualFunc(got, map[uint64][]string{1: {"app"}}, slices.Equal) {
			t.Errorf("the retired area holds %v, want every move under attempt 1", got)
		}
		for _, c := range []struct{ id, bucket, key string }{{"app.t", "i:by_m", "old"}, {"app.t", "i:by_x", "x"}, {"app.u", "r", string(binary.BigEndian.AppendUint64(nil, 1))}} {
			if got := retiredUnder(t, path, 1, c.id, c.bucket); !slices.Contains(got, c.key) {
				t.Errorf("retired/1/app/%s/%s holds %q, want %q", c.id, c.bucket, got, c.key)
			}
		}
		readEngine(t, path, func(tx *bbolt.Tx) error {
			v := tx.Bucket([]byte("app")).Bucket([]byte("app.t")).Bucket([]byte("c")).Get([]byte("rows"))
			if len(v) != 8 || binary.BigEndian.Uint64(v) != 12 {
				t.Errorf("the stored total = %x, want 12", v)
			}
			return nil
		})
	})
}

func TestCommitPointScalesWithBuckets(t *testing.T) {
	var stored, built rebuildSide
	for _, c := range []struct {
		name          string
		stored, build contract
		upgrade       outcome
		populated     bool // the stored index holds one entry per row, which the commit point retires
	}{
		{name: "clearing", stored: clearable(), build: revised(clearable(), "app.t", "b"), upgrade: clearsOne("app.t", bolttable.ClearCodec)},
		{
			name: "replacing a populated index and a counter", stored: stored.declaring(storedPair(), "i1", "c1", 1, nil),
			build: built.declaring(storedPair(), "i2", "c2", 2, nil), populated: true,
			upgrade: func(t *testing.T, path string, c contract) {
				openKeepingRetired(t, path, c, func(*bolttable.ReadTx) {})
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			pages := func(rows int) int {
				path := createContract(t, c.stored)
				putRows(t, path, "app", "app.t", manyRows(rows))
				if c.populated {
					writeEngine(t, path, func(tx *bbolt.Tx) error {
						ix := tx.Bucket([]byte("app")).Bucket([]byte("app.t")).Bucket([]byte("i:by_m"))
						for k := range rows {
							if err := ix.Put(binary.BigEndian.AppendUint64(nil, uint64(k)), nil); err != nil {
								return err
							}
						}
						return nil
					})
				}
				var stats []bbolt.TxStats
				restore := bolttable.SetCommitPointStatsHook(func(s bbolt.TxStats) { stats = append(stats, s) })
				defer restore()
				c.upgrade(t, path, c.build)
				if len(stats) != 1 {
					t.Fatalf("%d commit points recorded, want 1", len(stats))
				}
				if got := len(retiredUnder(t, path, 1, "app.t", "i:by_m")); c.populated && got != rows {
					t.Errorf("the retired index holds %d entries, want the stored %d", got, rows)
				}
				return int(stats[0].GetWrite())
			}
			small, large := pages(2_000), pages(200_000)
			if large > small+8 {
				t.Errorf("the commit point %s over 200,000 rows made %d write operations, over 2,000 made %d: want a bound independent of the row count", c.name, large, small)
			}
		})
	}
}

// retiredTxs records the retired area's deletion transactions, closes
// first, when set, after the first one, and, when release is set, holds
// the goroutine there until release is closed.
type retiredTxs struct {
	release chan struct{}
	first   chan struct{}
	keys    []int
	mu      sync.Mutex
}

func (r *retiredTxs) record(keys int) {
	r.mu.Lock()
	r.keys = append(r.keys, keys)
	first := len(r.keys) == 1
	r.mu.Unlock()
	if first && r.first != nil {
		close(r.first)
	}
	if first && r.release != nil {
		<-r.release
	}
}

func (r *retiredTxs) seen() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.keys)
}

func TestRetiredDeletionInChunks(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", manyRows(200_000))
	build := revised(cl, "app.t", "b")
	rec := &retiredTxs{}
	restoreWorkerHook(t, bolttable.SetRetiredTxHook(rec.record))
	var txs atomic.Int64
	holding, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	s, all := build.declare(t)
	db, err := bolttable.Open(t.Context(), path, s, retiredFault(bolttable.Options{Name: "app"}, func() error {
		if txs.Add(1) == 2 {
			close(holding)
			<-resume
		}
		return nil
	}))
	closeAtEnd(t, wantStore(t, db, err))
	users := all["app.t"].(*bolttable.Table[uint64, row])
	await(t, holding, "the deletion's second transaction")
	var during int64
	done := make(chan error, 1)
	go func() {
		done <- db.Update(t.Context(), func(tx *bolttable.Tx) error {
			during = txs.Load()
			return users.Put(tx, 1, &row{N: 1})
		})
	}()
	waitsForWriter(t, "bolttable/v2.(*DB).update(")
	release()
	if err := await(t, done, "the writer's Update"); err != nil {
		t.Fatal(err)
	}
	if during != 2 {
		t.Errorf("a writer waiting on the deletion's second transaction ran when %d of them had begun, want right after the second", during)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatal(err)
	}
	keys := rec.seen()
	if len(keys) < 200 {
		t.Errorf("the deletion ran %d transactions for 200,000 keys, want at least 200", len(keys))
	}
	for i, k := range keys {
		if k > 1000 {
			t.Errorf("retired transaction %d deleted %d keys, want at most 1,000", i, k)
		}
	}
	closeDB(t, db)
	if n, _ := retiredKeys(t, path); n != 0 {
		t.Errorf("%d retired keys left after the deletion finished", n)
	}

	t.Run("a fence stops it and the next open finishes it", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		rec := &retiredTxs{release: make(chan struct{}), first: make(chan struct{})}
		release := sync.OnceFunc(func() { close(rec.release) })
		defer release()
		var db *bolttable.DB
		restoreAfterClose(t, &db, bolttable.SetRetiredTxHook(rec.record))
		f := &metaFault{}
		db, err := openWith(t, path, build, bolttabletest.WithFaults(bolttable.Options{}, f.faults()))
		if err != nil {
			t.Fatal(err)
		}
		await(t, rec.first, "the deletion's first transaction")
		f.armed.Store(true)
		release()
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttable.ErrCommitUnknown) {
			t.Fatalf("the fenced deletion answered %v, want it stopped by its commit of unknown outcome", err)
		}
		if keys := rec.seen(); len(keys) != 2 {
			t.Errorf("the deletion ran %d transactions after the fence, want it stopped at the fenced one", len(keys)-2)
		}
		if _, ok := errors.AsType[*bolttable.DrainError](db.Close(closeContext(t))); ok {
			t.Fatal("the fenced store's Close left its deletion running")
		}
		left, _ := retiredKeys(t, path)
		if left == 0 {
			t.Fatal("the fence left no retired key")
		}
		restore := bolttable.SetRetiredTxHook(nil)
		restoreAfterClose(t, &db, restore)
		db, _ = openUnder(t, path, build)
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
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
		before := tableKeys(t, path, "app", "app.t")
		rec := &retiredTxs{}
		inTx, proceed := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(proceed) })
		defer release()
		var once sync.Once
		restoreWorkerHook(t, bolttable.SetRetiredTxHook(rec.record))
		db, err := openWith(t, path, build, retiredFault(bolttable.Options{}, func() error {
			once.Do(func() { close(inTx); <-proceed })
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
		await(t, inTx, "the deletion's first transaction, before its commit")
		ctx, closed := closeContext(t), make(chan error, 1)
		go func() { closed <- db.Close(ctx) }()
		blockedIn(t, "select", "bolttable/v2.(*handle).drain(", "bolttable/v2.(*DB).Close(")
		release()
		if err := await(t, closed, "Close"); err != nil {
			t.Fatal(err)
		}
		if _, ok := errors.AsType[*bolttable.ClosedError](join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db)); !ok {
			t.Error("the deletion Close stopped did not answer *ClosedError")
		}
		seen := rec.seen()
		if len(seen) != 1 {
			t.Fatalf("the deletion ran %d transactions, want only the one under way when Close began", len(seen))
		}
		if left, _ := retiredKeys(t, path); left == 0 || left != before-seen[0] {
			t.Errorf("%d retired keys left of %d after a transaction that deleted %d, want that transaction committed and the rest left", left, before, seen[0])
		}
	})

	t.Run("Close does not wait out a retry's pause", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		full := retiredFault(bolttable.Options{Logger: slog.New(slog.DiscardHandler)}, func() error { return errors.New("no space left on device") })
		// The bubble's clock moves only while every goroutine in it is
		// durably blocked, so Close's own work takes none of it.
		synctest.Test(t, func(t *testing.T) {
			db, err := openWith(t, path, build, full)
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if !parked("select", "bolttable/v2.(*DB).pauseUntil(", "bolttable/v2.(*DB).maintain(") {
				t.Fatal("the failing deletion is not in its retry pause")
			}
			start := time.Now()
			if err := db.Close(closeContext(t)); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(start); took != 0 {
				t.Errorf("Close during the deletion's retry pause took %v of the bubble's clock, want it to end the pause at once", took)
			}
			if _, ok := errors.AsType[*bolttable.ClosedError](join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db)); !ok {
				t.Error("the deletion stopped by Close did not answer *ClosedError")
			}
		})
		if left, _ := retiredKeys(t, path); left == 0 {
			t.Error("a failing deletion left no retired key")
		}
	})
	t.Run("a drain failing as the deletion stops resumes it", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", manyRows(20_000))
		stopping, proceed := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(proceed) })
		defer release()
		var once sync.Once
		restoreWorkerHook(t, bolttable.SetRetiredStopHook(func(err error) {
			if _, ok := errors.AsType[*bolttable.ClosedError](err); ok {
				once.Do(func() { close(stopping) })
				<-proceed
			}
		}))
		db, err := openWith(t, path, build, bolttable.Options{})
		if err != nil {
			t.Fatal(err)
		}
		inView, leave := make(chan struct{}), make(chan struct{})
		leaveView := sync.OnceFunc(func() { close(leave) })
		defer leaveView()
		viewDone := make(chan error, 1)
		go func() {
			viewDone <- db.View(t.Context(), func(*bolttable.ReadTx) error {
				close(inView)
				<-leave
				return nil
			})
		}()
		await(t, inView, "the View")
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- db.Close(ctx) }()
		await(t, stopping, "the deletion's stop for the drain")
		cancel()
		if err := await(t, closed, "Close"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Close with a View in flight = %v, want *DrainError for its cancelled context", err)
		} else if _, ok := errors.AsType[*bolttable.DrainError](err); !ok {
			t.Fatalf("Close with a View in flight = %v, want *DrainError", err)
		}
		release()
		leaveView()
		if err := await(t, viewDone, "the View"); err != nil {
			t.Fatal(err)
		}
		if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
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
	restore := sync.OnceFunc(func() { restoreRollback() })
	t.Cleanup(restore)
	db, err := openWith(t, path, revised(cl, "app.t", "b"), retiredFault(bolttable.Options{}, func() error {
		once.Do(func() { restoreRollback = bolttable.SetRollbackPanicFirst() })
		return failed
	}))
	if err != nil {
		t.Fatal(err)
	}
	werr := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db)
	if !errors.Is(werr, failed) || errors.Is(werr, bolttable.ErrWriteFenced) || !slices.Equal(panicValues(werr), []any{"engine rollback"}) {
		t.Fatalf("the deletion whose rollback panicked stopped with %v, want its transaction's error joined once with the rollback's *PanicError", werr)
	}
	if _, ok := errors.AsType[*bolttable.PanicError](fenceOf(t, db).Cause); !ok {
		t.Errorf("the fence's Cause = %v, want the rollback's *PanicError", fenceOf(t, db).Cause)
	}
	closeAbandoned(t, db)
	restore()
	reopened, err := openWith(t, path, revised(cl, "app.t", "b"), bolttable.Options{})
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
	restore := sync.OnceFunc(bolttable.SetRetiredTxHook(rec.record))
	var db *bolttable.DB
	restoreAfterClose(t, &db, restore)
	f := &metaFault{}
	db, err := openWith(t, path, build, bolttabletest.WithFaults(bolttable.Options{}, f.faults()))
	if err != nil {
		t.Fatal(err)
	}
	release := sync.OnceFunc(func() { close(rec.release) })
	t.Cleanup(release)
	pending := len(pendingOf(t, db))
	f.armed.Store(true)
	release()
	if err := join(t, "the fenced deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttable.ErrCommitUnknown) {
		t.Fatalf("the deletion under the meta fault answered %v, want its commit of unknown outcome", err)
	}
	if _, ok := errors.AsType[*bolttable.DrainError](db.Close(closeContext(t))); ok {
		t.Fatal("the fenced store's Close left its deletion running")
	}
	restore()
	if left, _ := retiredKeys(t, path); left == 0 {
		t.Fatal("the fence left no retired key")
	}
	db, _ = openUnder(t, path, build)
	if r := db.UpgradeReport(); r.Attempt != 0 || r.Copy != "" || len(r.Cleared) != 0 {
		t.Errorf("the quiet open's UpgradeReport = %+v, want it to change nothing", r)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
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

// marksOver opens path under c and answers the log revisions retained
// after it, each one's entry, and the head and lastmark it left.
func marksOver(t *testing.T, path string, c contract) (retained []uint64, head, lastMark uint64, entries map[uint64][]byte) {
	t.Helper()
	db, _ := openUnder(t, path, c)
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
	db, tables := openUnder(t, path, stored)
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
	revs, head, lastMark, entries := marksOver(t, path, build)
	if head != head0+1 || lastMark != head || len(revs) != len(revs0)+1 {
		t.Fatalf("the open moved the head from %d to %d with lastmark %d and %d entries added, want one mark at %d", head0, head, lastMark, len(revs)-len(revs0), head0+1)
	}
	if e := entries[head]; len(e) == 0 || e[0] != markKind {
		t.Errorf("the entry at %d is %x, want a kind-1 reserved mark", head, e)
	}
	db, _ = openUnder(t, path, build)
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
			db, _ := openUnder(t, path, tc.stored)
			head0, mark0, _ := logState(t, db)
			closeDB(t, db)
			_, head, lastMark, entries := marksOver(t, path, tc.build)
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
		db, tables := openUnder(t, path, clearable())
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

// TestNoReadAfterTheCommitPoint: the open reads its report's state in the
// commit point's own transaction, so a planning-style library read that
// fails once that transaction has begun cannot fail an open whose upgrade
// committed: the open serves, its report names the clear's entry, and the
// next open is quiet. The hook is restored only after the store's close has
// joined its workers.
func TestNoReadAfterTheCommitPoint(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	var upgrading atomic.Bool
	restore := bolttable.SetFaultHook(func(site string) {
		if site == "upgrade" {
			upgrading.Store(true)
		}
		if site == "library read" && upgrading.Load() {
			memoryFault()
		}
	})
	t.Cleanup(restore)
	db, err := openWith(t, path, revised(cl, "app.t", "b"), bolttable.Options{})
	report := wantStore(t, db, err).UpgradeReport()
	closeDB(t, db)
	restore()
	if report.Attempt != 1 || len(report.Cleared) != 1 || report.Cleared[0].Table != "app.t" {
		t.Errorf("the report = %+v, want attempt 1 and app.t's entry", report)
	}
	db, _ = openUnder(t, path, revised(cl, "app.t", "b"))
	quiet := db.UpgradeReport()
	closeDB(t, db)
	if quiet.Attempt != 0 || quiet.Cleared != nil {
		t.Errorf("the next open's report = %+v, want a quiet open", quiet)
	}
}

func reportContracts() (stored, next contract) {
	stored = contract{
		namespaces: []cns{{id: "app"}, {id: "cache", clearable: true}},
		tables: []ctable{
			{ns: "app", id: "app.t", name: "t", prefix: 1, rev: "a", removals: []bolttable.Removal{{Kind: bolttable.RemoveCascade, Name: "back", Revision: "k0"}}},
			{ns: "app", id: "app.u", name: "u", prefix: 2, rev: "a"},
			{ns: "app", id: "app.v", name: "v", prefix: 6, rev: "a"},
			{ns: "cache", id: "cache.c", name: "c", prefix: 3, rev: "a"},
		},
	}
	stored = stored.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		for _, ix := range []struct {
			name   string
			unique bool
		}{{"by_n", false}, {"old", false}, {"old2", false}, {"uniq", true}, {"swap", true}} {
			declareIndex(t, tables["app.t"], ix.name, "r1", ix.unique)
		}
		declareCounter(t, tables["app.t"], "re_ct", "r1")
		declareCascade(t, tables["app.t"], tables["app.u"], "gone", "k1")
		declareIndex(t, tables["cache.c"], "cidx", "r1", false)
	})
	next = revised(stored, "cache.c", "b").with("cache.c", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("gone"), Revision: "b+j1"}}
	}).with("app.t", func(d *ctable) {
		d.removals = []bolttable.Removal{
			{Kind: bolttable.RemoveIndex, Name: "uniq", Revision: "r1"},
			{Kind: bolttable.RemoveIndex, Name: "swap", Revision: "r1"},
			{Kind: bolttable.RemoveCascade, Name: "gone", Revision: "k1"},
		}
	}).with("app.u", func(d *ctable) {
		d.value = jsonValue[moreMembers]()
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}, {Path: bolttable.Member("stale"), Revision: "z+j1"}}
	}).with("app.v", func(d *ctable) { d.name = "v2" })
	next.namespaces = append(next.namespaces, cns{id: "extra"})
	next.tables = append(next.tables, ctable{ns: "app", id: "app.w", name: "w", prefix: 4, rev: "a"}, ctable{ns: "extra", id: "extra.e", name: "e", prefix: 5, rev: "a"})
	next = next.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareIndex(t, tables["app.t"], "by_n", "r2", false)
		declareIndex(t, tables["app.t"], "swap", "r2", false)
		declareCounter(t, tables["app.t"], "total", "c1")
		declareCounter(t, tables["app.t"], "re_ct", "r2")
		declareCascade(t, tables["app.t"], tables["app.w"], "own", "k1")
		declareCascade(t, tables["app.t"], tables["cache.c"], "back", "k0")
	})
	return stored, next
}

func TestUpgradeReport(t *testing.T) {
	stored, next := reportContracts()
	path := createContract(t, stored)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`})
	putRows(t, path, "app", "app.u", map[uint64]string{1: `{"n":1}`})
	putRows(t, path, "cache", "cache.c", map[uint64]string{1: `{"n":1}`})
	db, err := openWith(t, path, next, bolttable.Options{})
	if err != nil {
		t.Fatalf("the upgrade: %v", err)
	}
	report, pending := db.UpgradeReport(), pendingOf(t, db)
	for _, l := range [][]string{report.Created, report.Rebuilt, report.Removed, report.Recorded} {
		if len(l) > 0 {
			l[0] = "changed"
		}
	}
	if again := db.UpgradeReport(); slices.Contains(slices.Concat(again.Created, again.Rebuilt, again.Removed, again.Recorded), "changed") {
		t.Error("UpgradeReport answers the DB's own slices, want copies")
	}
	report = db.UpgradeReport()
	closeDB(t, db)
	db, _ = openUnder(t, path, next)
	quiet := db.UpgradeReport()
	closeDB(t, db)
	copies, err := bolttable.Copies(path, nil)
	if err != nil || len(copies) != 1 {
		t.Fatalf("Copies = %+v (%v), want one", copies, err)
	}
	if report.Attempt != 1 {
		t.Errorf("Attempt = %d, want 1, the file's first", report.Attempt)
	}
	if report.Copy != copies[0].Path {
		t.Errorf("Copy = %q, want %q", report.Copy, copies[0].Path)
	}
	for _, f := range []struct {
		name      string
		got, want []string
	}{
		{"Created", report.Created, []string{"app.t cascade back (revision k0)", "app.t cascade own (revision k1)", "app.t counter total (revision c1)", "app.w", "extra.e"}},
		{"Rebuilt", report.Rebuilt, []string{"app.t counter re_ct (revision r2)", "app.t index by_n (revision r2)", "app.t index swap (revision r2)"}},
		{"Removed", report.Removed, []string{
			"app.t cascade back (reserved under revision k0)", "app.t cascade gone (revision k1)",
			"app.t index [*] (revision [*])", "app.t index [*] (revision [*])", "app.t unique index uniq (revision r1)",
		}},
		{"Recorded", report.Recorded, []string{
			"app.t cascade gone (reserved under revision k1)", "app.t unique index swap (reserved under revision r1)",
			"app.t unique index uniq (reserved under revision r1)", "app.u", `app.u member "hold" (reserved under revision a+j1)`, "app.v2",
		}},
	} {
		if !slices.Equal(f.got, f.want) {
			t.Errorf("%s = %q, want %q", f.name, f.got, f.want)
		}
	}
	if len(report.Cleared) != 1 || len(pending) != 1 || report.Cleared[0].Table != "cache.c" || report.Cleared[0].Reason != bolttable.ClearCodec ||
		report.Cleared[0].Generation != pending[0].Generation || len(report.Cleared[0].Findings) == 0 {
		t.Errorf("Cleared = %+v, want cache.c's codec entry with its findings, as the open's PendingResets holds it (%+v)", report.Cleared, pending)
	}
	if len(report.Damaged) != 0 {
		t.Errorf("Damaged = %+v, want none", report.Damaged)
	}
	if quiet.Attempt != 0 || quiet.Copy != "" || quiet.Cleared != nil || quiet.Created != nil || quiet.Rebuilt != nil || quiet.Removed != nil || quiet.Recorded != nil {
		t.Errorf("a quiet open's report = %+v, want it empty", quiet)
	}
	putRows(t, path, "cache", "cache.c", map[uint64]string{2: `{"n":2}`})
	later := revised(next, "cache.c", "c")
	later.tables = append(later.tables, ctable{ns: "app", id: "app.x", name: "x", prefix: 7, rev: "a"})
	db, err = openWith(t, path, later, bolttable.Options{})
	if err != nil {
		t.Fatalf("the next clear: %v", err)
	}
	if again := db.UpgradeReport(); again.Attempt != 2 || !slices.Equal(again.Created, []string{"app.x"}) || again.Removed != nil || again.Recorded != nil {
		t.Errorf("the next clear's report = %+v, want Attempt 2, app.x created and the stored reservations not listed again", again)
	}
	closeDB(t, db)
}

func TestUpgradeReportKeepsADeclaredTombstone(t *testing.T) {
	stored, next := reportContracts()
	next = next.with("app.t", func(d *ctable) {
		d.removals = append(slices.Clone(d.removals), bolttable.Removal{Kind: bolttable.RemoveCascade, Name: "back", Revision: "k0"})
	})
	path := createContract(t, stored)
	putRows(t, path, "cache", "cache.c", map[uint64]string{1: `{"n":1}`})
	db, err := openWith(t, path, next, bolttable.Options{})
	report := wantStore(t, db, err).UpgradeReport()
	closeDB(t, db)
	if !slices.Contains(report.Created, "app.t cascade back (revision k0)") || slices.Contains(report.Removed, "app.t cascade back (reserved under revision k0)") {
		t.Errorf("Created = %q, Removed = %q; want the cascade created and its reservation, still declared, kept", report.Created, report.Removed)
	}
	db, err = openWith(t, path, reportedNext(t), bolttable.Options{})
	if r := wantStore(t, db, err).UpgradeReport(); !slices.Contains(r.Removed, "app.t cascade back (reserved under revision k0)") {
		t.Errorf("a build that no longer declares the tombstone reports Removed = %q, want the stored reservation withdrawn", r.Removed)
	}
	closeDB(t, db)
}

// reportedNext is reportContracts' next build with cache.c's revision
// moved on, so its open clears cache.c again.
func reportedNext(t *testing.T) contract {
	t.Helper()
	_, next := reportContracts()
	return revised(next, "cache.c", "c")
}

func TestRetiredDeletionBoundsBytesBeforeEachKey(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	// Two 600 KiB rows pass the 1 MiB bound together, and the 1.5 MiB row
	// is past it alone: each is deleted in a transaction of its own, and
	// the emptied buckets, charged to the bound, in one more.
	big, larger := string(make([]byte, 600<<10)), string(make([]byte, 3<<19))
	putRows(t, path, "app", "app.t", map[uint64]string{1: big, 2: big, 3: larger})
	rec := &retiredTxs{}
	restoreWorkerHook(t, bolttable.SetRetiredTxHook(rec.record))
	db, err := openWith(t, path, revised(cl, "app.t", "b"), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	if keys := rec.seen(); !slices.Equal(keys, []int{1, 1, 1, 0}) {
		t.Errorf("the deletion's transactions deleted %v keys, want [1 1 1 0]: no transaction passes 1 MiB but by its first entry, a bucket's removal included", keys)
	}
}

func TestRetiredDeletionRetriesThreeTimes(t *testing.T) {
	cl := clearable()
	full := errors.New("no space left on device")
	for _, c := range []struct {
		name     string
		failures int32
		drain    bool // a Close whose drain fails during the first retry pause
		want     error
	}{
		{name: "three failures in a row, then a commit", failures: 3},
		{name: "a fourth failure in a row", failures: 4, want: full},
		{name: "a fourth failure across a failed drain", failures: 4, drain: true, want: full},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, cl)
			putRows(t, path, "app", "app.t", manyRows(10))
			var txs atomic.Int32
			var mu sync.Mutex
			var at []time.Time
			o := retiredFault(bolttable.Options{Logger: slog.New(slog.DiscardHandler)}, func() error {
				mu.Lock()
				at = append(at, time.Now())
				mu.Unlock()
				if txs.Add(1) <= c.failures {
					return full
				}
				return nil
			})
			synctest.Test(t, func(t *testing.T) {
				db, err := openWith(t, path, revised(cl, "app.t", "b"), o)
				if err != nil {
					t.Fatal(err)
				}
				if c.drain {
					failDrain(t, db)
				}
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, c.want) {
					t.Errorf("the deletion stopped with %v, want %v: a failed transaction is retried three times", err, c.want)
				}
				if err := db.Close(closeContext(t)); err != nil {
					t.Fatal(err)
				}
			})
			if n := txs.Load(); n != 4 {
				t.Errorf("the deletion ran %d transactions, want 4: the first and three retries", n)
			}
			for i := 1; i < len(at); i++ {
				if gap := at[i].Sub(at[i-1]); gap != time.Second {
					t.Errorf("transaction %d began %v after the one before, want the one-second retry pause", i+1, gap)
				}
			}
			if left, _ := retiredKeys(t, path); (left == 0) != (c.want == nil) {
				t.Errorf("%d retired keys left, want them gone only when a retry committed", left)
			}
		})
	}
}

// failDrain runs a Close of db whose drain fails, inside the caller's
// synctest bubble, and answers the holders its *DrainError named: a View
// holds the handle while Close begins, the deletion parked in its retry
// pause sees the drain and leaves, then Close's context ends and the View
// leaves, so the handle serves again.
func failDrain(t *testing.T, db *bolttable.DB) []bolttable.Holder {
	t.Helper()
	synctest.Wait()
	inView, leave := make(chan struct{}), make(chan struct{})
	viewDone := make(chan error, 1)
	go func() {
		viewDone <- db.View(t.Context(), func(*bolttable.ReadTx) error {
			close(inView)
			<-leave
			return nil
		})
	}()
	release := sync.OnceFunc(func() { close(leave) })
	defer release()
	<-inView
	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- db.Close(ctx) }()
	synctest.Wait()
	cancel()
	err := <-closed
	de, ok := errors.AsType[*bolttable.DrainError](err)
	if !ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("the Close with a View in flight = %v, want its drain failed by its cancelled context", err)
	}
	release()
	if err := <-viewDone; err != nil {
		t.Fatal(err)
	}
	return de.Holders
}
