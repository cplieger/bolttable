package bolttable_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"go.etcd.io/bbolt"
)

// stagedRows is app.t's rows in the upgrade fixture: three staging chunks.
const stagedRows = 25_000

// upgradeFixture is the upgrade tests' schema: namespace app, clearable,
// with app.t (prefix 1) and app.u (prefix 2), each row-valued under JSON
// revision a. Its build adds app.t's non-unique index by_n, one entry per
// row naming its N, and moves app.u to revision b, so its open stages the
// index and clears app.u, and every step kind of the upgrade runs.
type upgradeFixture struct {
	s    *bolttable.Schema
	ns   *bolttable.Namespace
	t, u *bolttable.Table[uint64, row]
	byN  *bolttable.Index[uint64, row]
}

// newUpgradeFixture declares the fixture as stored, or as its build when
// built is set.
func newUpgradeFixture(built bool) (*upgradeFixture, error) {
	return newUpgradeFixtureWith(built, rowEntries)
}

// newUpgradeFixtureWith is newUpgradeFixture with by_n's function entries.
func newUpgradeFixtureWith(built bool, entries func(uint64, *row) ([]bolttable.Entry, error)) (*upgradeFixture, error) {
	return declareUpgradeFixture(built, built, entries)
}

// indexOnlyFixture is the fixture's build with app.u kept at revision a:
// its open stages the index and clears nothing, so it takes no copy.
func indexOnlyFixture(t *testing.T) *upgradeFixture {
	t.Helper()
	f, err := declareUpgradeFixture(true, false, rowEntries)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func declareUpgradeFixture(indexed, cleared bool, entries func(uint64, *row) ([]bolttable.Entry, error)) (*upgradeFixture, error) {
	s, err := bolttable.NewSchema("app")
	if err != nil {
		return nil, err
	}
	ns, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app", Clearable: true})
	if err != nil {
		return nil, err
	}
	f := &upgradeFixture{s: s, ns: ns}
	if f.t, err = bolttable.DefineTable(ns, 1, "app.t", bolttable.Uint64Key{}, bolttable.JSON[row](bolttable.JSONOptions{Revision: "a"}), bolttable.TableOptions{ID: "app.t"}); err != nil {
		return nil, err
	}
	rev := "a"
	if cleared {
		rev = "b"
	}
	if f.u, err = bolttable.DefineTable(ns, 2, "app.u", bolttable.Uint64Key{}, bolttable.JSON[row](bolttable.JSONOptions{Revision: rev}), bolttable.TableOptions{ID: "app.u"}); err != nil {
		return nil, err
	}
	if indexed {
		if f.byN, err = bolttable.DefineIndex(f.t, "by_n", bolttable.IndexOptions{Revision: "i1"}, entries); err != nil {
			return nil, err
		}
	}
	return f, nil
}

func mustUpgradeFixture(t *testing.T, built bool) *upgradeFixture {
	t.Helper()
	f, err := newUpgradeFixture(built)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// upgradeFile creates the fixture's stored file with stagedRows rows in
// app.t and ten in app.u, and answers its path.
func upgradeFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := returns2(t, "Create", func() (*bolttable.DB, error) {
		return bolttable.Create(t.Context(), path, mustUpgradeFixture(t, false).s, storeOptions(), nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	putRows(t, path, "app", "app.t", manyRows(stagedRows))
	putRows(t, path, "app", "app.u", manyRows(10))
	return path
}

// openBuilt opens path under the fixture's build with f's faults; the DB
// closes when the test ends.
func openBuilt(t *testing.T, path string, f bolttabletest.Faults) (*bolttable.DB, error) {
	t.Helper()
	s := mustUpgradeFixture(t, true).s
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
		return bolttable.Open(t.Context(), path, s, bolttabletest.WithFaults(storeOptions(), f))
	})
	if db != nil {
		closeAtEnd(t, db)
	}
	return db, err
}

// finish opens path under the fixture's build with no fault, waits for
// its retired area's deletion and closes it, so the file holds the
// upgrade's result with nothing retired.
func finish(t *testing.T, path string) {
	t.Helper()
	db, err := openBuilt(t, path, bolttabletest.Faults{})
	if err != nil {
		t.Fatalf("the open after the interruption: %v", err)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatalf("the retired area's deletion after the interruption: %v", err)
	}
	closeDB(t, db)
	if n, b := retiredKeys(t, path); n != 0 || b {
		t.Errorf("after the finishing open: %d retired keys, buckets %v, want none", n, b)
	}
	if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
		t.Errorf("after the finishing open the library holds %v, want no attempt and no staging", left)
	}
}

// liveTree reads the closed store at path: every key and bucket sequence
// of each namespace bucket by its path, and the stored manifests and
// generation record: what an upgrade changes and what a reader reads.
func liveTree(t *testing.T, path string) map[string]string {
	t.Helper()
	out := map[string]string{}
	var walk func(at string, b *bbolt.Bucket) error
	walk = func(at string, b *bbolt.Bucket) error {
		out[at+" sequence"] = strconv.FormatUint(b.Sequence(), 10)
		return b.ForEach(func(k, v []byte) error {
			if v == nil {
				return walk(at+"/"+string(k), b.Bucket(k))
			}
			out[at+"/"+string(k)] = string(v)
			return nil
		})
	}
	readEngine(t, path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		out["generation"] = string(lib.Get([]byte("generation")))
		if err := walk("manifest", lib.Bucket([]byte("manifest"))); err != nil {
			return err
		}
		return tx.ForEach(func(name []byte, b *bbolt.Bucket) error {
			if bytes.Equal(name, bolttable.LibraryBucket) {
				return nil
			}
			return walk(string(name), b)
		})
	})
	return out
}

// sameLive fails the test when the file at path no longer holds want's
// live tree, naming the first paths that differ.
func sameLive(t *testing.T, path, what string, want map[string]string) {
	t.Helper()
	got := liveTree(t, path)
	if maps.Equal(got, want) {
		return
	}
	var diffs []string
	for _, k := range slices.Sorted(maps.Keys(want)) {
		if got[k] != want[k] {
			diffs = append(diffs, k)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[k]; !ok {
			diffs = append(diffs, k+" (added)")
		}
	}
	t.Errorf("%s: the live tables differ at %d paths, first %v", what, len(diffs), diffs[:min(len(diffs), 5)])
}

// upgradedTree is the live tree an uninterrupted open of the fixture's
// build leaves. That open stages the index and clears app.u under one
// attempt, the file's first.
func upgradedTree(t *testing.T) map[string]string {
	t.Helper()
	path := upgradeFile(t)
	db, err := openBuilt(t, path, bolttabletest.Faults{})
	if err != nil {
		t.Fatal(err)
	}
	if a := db.UpgradeReport().Attempt; a != 1 {
		t.Errorf("UpgradeReport.Attempt = %d, want 1: staging and the clear share the file's first attempt", a)
	}
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	readEngine(t, path, func(tx *bbolt.Tx) error {
		if a := tx.Bucket(bolttable.LibraryBucket).Get([]byte("attempts")); binary.BigEndian.Uint64(a) != 1 {
			t.Errorf("the attempts record = %x, want 1: one attempt issued", a)
		}
		return nil
	})
	return liveTree(t, path)
}

// errStepFault is the step failure the tests' faults answer.
var errStepFault = errors.New("no space left on device")

// at answers f at the step of kind and ordinal n (any ordinal when n is 0),
// nil at every other.
func at(kind bolttabletest.UpgradeStepKind, n int, f error) func(bolttabletest.UpgradeStep) error {
	return func(s bolttabletest.UpgradeStep) error {
		if s.Kind == kind && (n == 0 || s.N == n) {
			return f
		}
		return nil
	}
}

// crashedAttempt leaves path as an open crashed after its first staging
// chunk leaves it: attempt and one chunk's staging, the live tables as
// stored.
func crashedAttempt(t *testing.T, path string) {
	t.Helper()
	if _, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: at(bolttabletest.StepChunk, 2, bolttabletest.ErrCrash)}); !errors.Is(err, bolttabletest.ErrCrash) {
		t.Fatalf("the crashed open answered %v, want ErrCrash", err)
	}
	if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
		t.Fatalf("the crashed open left %v, want attempt and staging", left)
	}
}

// openRefused fails the test at once when the open admitted db, since a
// raw read of the file waits on an admitted engine, and reports err unless
// ok.
func openRefused(t *testing.T, db *bolttable.DB, err error, ok bool, want string) {
	t.Helper()
	if db != nil {
		t.Fatalf("the open admitted, want %s", want)
	}
	if !ok {
		t.Errorf("the open = %v, want %s", err, want)
	}
}

// retiredStaged counts the entries under each retired/<attempt>/staging of
// the closed store, by attempt.
func retiredStaged(t *testing.T, path string) map[uint64]int {
	t.Helper()
	out := map[uint64]int{}
	readEngine(t, path, func(tx *bbolt.Tx) error {
		r := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("retired"))
		if r == nil {
			return nil
		}
		return r.ForEach(func(k, _ []byte) error {
			var walk func(b *bbolt.Bucket) error
			walk = func(b *bbolt.Bucket) error {
				return b.ForEach(func(name, v []byte) error {
					if v == nil {
						return walk(b.Bucket(name))
					}
					out[binary.BigEndian.Uint64(k)]++
					return nil
				})
			}
			if st := r.Bucket(k).Bucket([]byte("staging")); st != nil {
				return walk(st)
			}
			return nil
		})
	})
	return out
}

// retiredIndex answers the keys of retired/<attempt>/staging/app/app.t/i:by_n
// in the closed store, in order.
func retiredIndex(t *testing.T, path string, attempt uint64) []string {
	t.Helper()
	var keys []string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		b := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("retired"))
		for _, name := range [][]byte{binary.BigEndian.AppendUint64(nil, attempt), []byte("staging"), []byte("app"), []byte("app.t"), []byte("i:by_n")} {
			if b == nil {
				return nil
			}
			b = b.Bucket(name)
		}
		if b == nil {
			return nil
		}
		return b.ForEach(func(k, _ []byte) error {
			keys = append(keys, string(k))
			return nil
		})
	})
	return keys
}

// retiredAttempts reads the closed store's retired area: the names of the
// buckets under each retired/<attempt>/, by attempt.
func retiredAttempts(t *testing.T, path string) map[uint64][]string {
	t.Helper()
	out := map[uint64][]string{}
	readEngine(t, path, func(tx *bbolt.Tx) error {
		r := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("retired"))
		if r == nil {
			return nil
		}
		return r.ForEach(func(k, _ []byte) error {
			a := binary.BigEndian.Uint64(k)
			out[a] = []string{}
			return r.Bucket(k).ForEach(func(name, _ []byte) error {
				out[a] = append(out[a], string(name))
				return nil
			})
		})
	})
	return out
}

// stepCases are the steps of the fixture's open at which an interruption
// lands: each with the preparation it needs and whether the upgrade has
// finished once it lands.
var stepCases = []struct {
	name     string
	kind     bolttabletest.UpgradeStepKind
	n        int
	earlier  bool // an earlier attempt's staging is left first, so the open retires it
	finished bool
}{
	{name: "an earlier attempt's retirement", kind: bolttabletest.StepRetireAttempt, earlier: true},
	{name: "a staging chunk", kind: bolttabletest.StepChunk, n: 2},
	{name: "the copy", kind: bolttabletest.StepCopy},
	{name: "the commit point", kind: bolttabletest.StepCommit},
	{name: "the retired area's deletion", kind: bolttabletest.StepRetiredChunk, n: 1, finished: true},
}

func TestInterruptedUpgrade(t *testing.T) {
	want := upgradedTree(t)
	for _, c := range stepCases {
		t.Run("a failure of "+c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			n := c.n
			if c.finished {
				n = 0 // the deletion retries a failed transaction, so every one fails
			}
			db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: at(c.kind, n, errStepFault)})
			switch {
			case c.finished:
				if err != nil {
					t.Fatalf("the open = %v, want it to finish before the deletion fails", err)
				}
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, errStepFault) {
					t.Errorf("the failing deletion stopped with %v, want its transaction's failure", err)
				}
				closeDB(t, db)
				sameLive(t, path, "after the failed deletion", want)
			case !errors.Is(err, bolttable.ErrUpgrade) || !errors.Is(err, errStepFault) || errors.Is(err, bolttable.ErrCommitUnknown):
				t.Fatalf("the open = %v, want ErrUpgrade wrapping the step's failure, its outcome known", err)
			default:
				sameLive(t, path, "after the refused open", stored)
				left := libraryKeys(t, path, "attempt", "staging")
				if wantLeft := c.earlier; left["attempt"] != wantLeft || left["staging"] != wantLeft {
					t.Errorf("the refused open left %v, want attempt and staging %v: this open's attempt retired at once, an earlier one only by its own step", left, wantLeft)
				}
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
		t.Run("a kill in "+c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			cmd := exec.CommandContext(watchContext(t), os.Args[0])
			cmd.Env = append(os.Environ(), childEnv+"=upgrade-killed", childEnv+"_PATH="+path, killStepEnv+"="+fmt.Sprintf("%d:%d", c.kind, c.n))
			if out, err := cmd.CombinedOutput(); cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 3 {
				t.Fatalf("the child ended %v: %s", err, out)
			}
			waitForDeadHolder(t, path)
			if c.finished {
				sameLive(t, path, "after the kill", want)
			} else {
				sameLive(t, path, "after the kill", stored)
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	for _, c := range []struct {
		name    string
		kind    bolttabletest.UpgradeStepKind
		n       int
		earlier bool
	}{
		{name: "an earlier attempt's retirement", kind: bolttabletest.StepRetireAttempt, earlier: true},
		{name: "a staging chunk", kind: bolttabletest.StepChunk, n: 2},
		{name: "the commit point", kind: bolttabletest.StepCommit},
	} {
		t.Run("an engine commit failure of "+c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			var last atomic.Value
			var fired atomic.Bool
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if last.Load() == (bolttabletest.UpgradeStep{Kind: c.kind, N: c.n}) && fired.CompareAndSwap(false, true) {
					return syscall.ENOSPC
				}
				return commit()
			}))
			db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil }})
			openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommit) && !errors.Is(err, bolttable.ErrCommitUnknown), "ErrCommit joined under ErrUpgrade, its outcome known")
			sameLive(t, path, "after the failed commit", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] != c.earlier || left["staging"] != c.earlier {
				t.Errorf("the refused open left %v, want attempt and staging %v: this open's attempt retired at once, an earlier one kept by its failed retirement", left, c.earlier)
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
		t.Run("a commit hook that answers nil without the engine's commit in "+c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			var last atomic.Value
			var fired atomic.Bool
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if last.Load() == (bolttabletest.UpgradeStep{Kind: c.kind, N: c.n}) && fired.CompareAndSwap(false, true) {
					return nil
				}
				return commit()
			}))
			db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil }})
			openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommit) && !errors.Is(err, bolttable.ErrCommitUnknown), "ErrCommit joined under ErrUpgrade, its outcome known")
			sameLive(t, path, "after the commit the engine never made", stored)
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
		t.Run("a commit that panics in "+c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			var last atomic.Value
			var fired atomic.Bool
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if last.Load() == (bolttabletest.UpgradeStep{Kind: c.kind, N: c.n}) && fired.CompareAndSwap(false, true) {
					panic("the engine's commit")
				}
				return commit()
			}))
			db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil }})
			openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommit), "ErrCommit joined under ErrUpgrade")
			sameLive(t, path, "after the interrupted commit", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
				t.Errorf("the open interrupted in the engine left %v, want an attempt for the next open: it writes nothing more on that engine", left)
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	for _, c := range []struct {
		name string
		kind bolttabletest.UpgradeStepKind
		n    int
	}{{name: "the last chunk", kind: bolttabletest.StepChunk, n: (stagedRows + 9_999) / 10_000}, {name: "the commit point", kind: bolttabletest.StepCommit}} {
		t.Run("a cancellation at "+c.name+" of an index-only upgrade", func(t *testing.T) {
			path := upgradeFile(t)
			stored := liveTree(t, path)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var last atomic.Value
			var cancelled atomic.Bool
			var numbered, later atomic.Int32
			var mu sync.Mutex
			var ordinals []uint64
			o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{
				Upgrade: func(s bolttabletest.UpgradeStep) error {
					last.Store(s)
					if cancelled.Load() && s.Kind != bolttabletest.StepRetireAttempt {
						later.Add(1)
					}
					if s.Kind == c.kind && s.N == c.n {
						cancel()
						cancelled.Store(true)
					}
					return nil
				},
				BeforeMeta: func(m bolttabletest.Commit) {
					mu.Lock()
					ordinals = append(ordinals, m.N)
					mu.Unlock()
					if m.Library && last.Load() == (bolttabletest.UpgradeStep{Kind: c.kind, N: c.n}) {
						numbered.Add(1)
					}
				},
			})
			db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(ctx, path, indexOnlyFixture(t).s, o) })
			if db != nil {
				closeAtEnd(t, db)
			}
			openRefused(t, db, err, errors.Is(err, context.Canceled) && !errors.Is(err, bolttable.ErrUpgrade), "its context's cancellation alone")
			if n := numbered.Load(); n != 0 {
				t.Errorf("the cancelled step's commit reached BeforeMeta %d times, want none: the commit step checks the context before it numbers the attempt", n)
			}
			if n := later.Load(); n != 0 {
				t.Errorf("the cancelled open asked %d later steps, want none: each library transaction checks the context before its write", n)
			}
			// The commits that run take ordinals in turn: the cancelled step's
			// takes none, and the attempt's retirement takes the last.
			if wantN := map[bolttabletest.UpgradeStepKind][]uint64{bolttabletest.StepChunk: {1, 2, 3}, bolttabletest.StepCommit: {1, 2, 3, 4}}[c.kind]; !slices.Equal(ordinals, wantN) {
				t.Errorf("the commits BeforeMeta saw were numbered %v, want %v: a cancelled commit takes no number", ordinals, wantN)
			}
			sameLive(t, path, "after the cancelled open", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
				t.Errorf("the cancelled open left %v, want its attempt retired", left)
			}
			if got := retiredAttempts(t, path); !maps.EqualFunc(got, map[uint64][]string{1: {"staging"}}, slices.Equal) {
				t.Errorf("the retired area holds %v, want attempt 1's staging moved in whole", got)
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	t.Run("a cancellation inside a chunk's commit", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := bolttabletest.UpgradeStep{Kind: bolttabletest.StepChunk, N: 1}
		var last atomic.Value
		var cancelled atomic.Bool
		var later atomic.Int32
		var mu sync.Mutex
		indexed := map[uint64]bool{}
		f, err := declareUpgradeFixture(true, false, func(k uint64, v *row) ([]bolttable.Entry, error) {
			mu.Lock()
			indexed[k] = true
			mu.Unlock()
			return rowEntries(k, v)
		})
		if err != nil {
			t.Fatal(err)
		}
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, f.s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{
				Upgrade: func(s bolttabletest.UpgradeStep) error {
					last.Store(s)
					if cancelled.Load() && s.Kind != bolttabletest.StepRetireAttempt {
						later.Add(1)
					}
					return nil
				},
				BeforeMeta: func(m bolttabletest.Commit) {
					if m.Library && last.Load() == first {
						cancel()
						cancelled.Store(true)
					}
				},
			}))
		})
		if db != nil {
			closeAtEnd(t, db)
		}
		openRefused(t, db, err, errors.Is(err, context.Canceled) && !errors.Is(err, bolttable.ErrUpgrade), "its context's cancellation alone")
		if n := later.Load(); n != 0 {
			t.Errorf("after the cancellation inside chunk 1's commit the open asked %d later steps, want none: chunk 2 checks the context before its write", n)
		}
		mu.Lock()
		got := len(indexed)
		for k := range uint64(10_000) {
			if !indexed[k+1] {
				got = -1
			}
		}
		mu.Unlock()
		if got != 10_000 {
			t.Errorf("the index function ran for %d rows (-1: not every one of chunk 1's), want chunk 1's 10,000 alone: chunk 2 never ran", got)
		}
		sameLive(t, path, "after the cancelled open", stored)
		if got := retiredStaged(t, path); !maps.Equal(got, map[uint64]int{1: 10_000}) {
			t.Errorf("the retired area's staging entries = %v, want chunk 1's 10,000 under attempt 1: the cancellation came after its commit", got)
		}
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	// A hook that ends the open's context and answers its error fails the
	// operation it runs in: only the open's own two checks answer a
	// cancellation.
	for _, c := range []struct {
		name string
		kind bolttabletest.UpgradeStepKind
		in   string // "commit": the engine's commit answers it; "step": the step's fault does
	}{
		{name: "a chunk's commit failure as the context ends", kind: bolttabletest.StepChunk, in: "commit"},
		{name: "a chunk's fault as the context ends", kind: bolttabletest.StepChunk, in: "step"},
		{name: "the commit point's commit failure as the context ends", kind: bolttabletest.StepCommit, in: "commit"},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := upgradeFile(t)
			stored := liveTree(t, path)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var last atomic.Value
			var fired atomic.Bool
			t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
				if c.in == "commit" && last.Load() == (bolttabletest.UpgradeStep{Kind: c.kind, N: map[bool]int{true: 1}[c.kind == bolttabletest.StepChunk]}) && fired.CompareAndSwap(false, true) {
					cancel()
					return ctx.Err()
				}
				return commit()
			}))
			db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
				return bolttable.Open(ctx, path, mustUpgradeFixture(t, true).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
					last.Store(s)
					if c.in == "step" && s.Kind == c.kind && fired.CompareAndSwap(false, true) {
						cancel()
						return ctx.Err()
					}
					return nil
				}}))
			})
			if db != nil {
				closeAtEnd(t, db)
			}
			openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, context.Canceled), "the operation's failure under ErrUpgrade, its cause kept")
			if !fired.Load() {
				t.Fatal("the hook never fired")
			}
			sameLive(t, path, "after the failed open", stored)
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	// A step's fault is the operation's failure whatever it wraps: only
	// ErrCrash itself stops the open as a kill would, and only staging's
	// own refusal answers a *ContractError alone.
	for _, c := range []struct {
		name  string
		fault error
	}{
		{name: "a fault wrapping ErrCrash", fault: fmt.Errorf("a wrapped crash: %w", bolttabletest.ErrCrash)},
		{name: "a fault answering a *ContractError", fault: &bolttable.ContractError{}},
	} {
		t.Run(c.name+" is a failure", func(t *testing.T) {
			path := upgradeFile(t)
			db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
				if s.Kind == bolttabletest.StepChunk && s.N == 2 {
					return c.fault
				}
				return nil
			}})
			openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, c.fault), "the chunk's failure under ErrUpgrade, its fault kept")
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
				t.Errorf("the failed open left %v, want its attempt retired at once", left)
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	t.Run("a chunk's commit that ends the context after it committed", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var last atomic.Value
		var fired atomic.Bool
		t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
			if last.Load() == (bolttabletest.UpgradeStep{Kind: bolttabletest.StepChunk, N: 1}) && fired.CompareAndSwap(false, true) {
				if err := commit(); err != nil {
					return err
				}
				cancel()
				return ctx.Err()
			}
			return commit()
		}))
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, mustUpgradeFixture(t, true).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil }}))
		})
		if db != nil {
			closeAtEnd(t, db)
		}
		openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommitUnknown) && errors.Is(err, context.Canceled), "the chunk's unknown commit under ErrUpgrade, its cause kept")
		sameLive(t, path, "after the open whose chunk committed", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
			t.Errorf("the open whose chunk's commit it cannot know left %v, want its attempt and staging for the next open", left)
		}
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	t.Run("a cancellation at a last chunk that writes nothing", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		// The last chunk's rows produce no entry, so its transaction has no
		// write to commit.
		f, err := newUpgradeFixtureWith(true, func(k uint64, v *row) ([]bolttable.Entry, error) {
			if k > 20_000 {
				return nil, nil
			}
			return rowEntries(k, v)
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var copied atomic.Bool
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, f.s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
				switch {
				case s.Kind == bolttabletest.StepChunk && s.N == (stagedRows+9_999)/10_000:
					cancel()
				case s.Kind == bolttabletest.StepCopy:
					copied.Store(true)
				}
				return nil
			}}))
		})
		if db != nil {
			closeAtEnd(t, db)
		}
		openRefused(t, db, err, errors.Is(err, context.Canceled) && !errors.Is(err, bolttable.ErrUpgrade), "its context's cancellation alone")
		if copied.Load() {
			t.Error("the open reached its copy: the last chunk's commit step checks the context before it finds nothing to write")
		}
		sameLive(t, path, "after the cancelled open", stored)
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	t.Run("a retirement commit that answers a cancellation of its own", func(t *testing.T) {
		path := upgradeFile(t)
		crashedAttempt(t, path)
		var last atomic.Value
		var fired atomic.Bool
		t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
			if last.Load() == (bolttabletest.UpgradeStep{Kind: bolttabletest.StepRetireAttempt}) && fired.CompareAndSwap(false, true) {
				if err := commit(); err != nil {
					return err
				}
				return context.Canceled
			}
			return commit()
		}))
		db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil }})
		openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommitUnknown) && errors.Is(err, context.Canceled), "the commit's failure, its own cause kept, under ErrUpgrade: the open's context is live")
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	// The copy's own context checks, between its engine's commits and at
	// its pending file's commit, own its cancellation; a hook's error is a
	// failure even when the context ended too.
	for _, c := range []struct {
		name   string
		answer bool // the copy's first commit answers the context's error
		rows   int  // app.u's rows: 900,000 take the copy past one engine commit
	}{
		{name: "a cancellation inside the copy", rows: 900_000},
		{name: "a copy failure as the context ends", answer: true, rows: 900_000},
		{name: "a cancellation in the copy's only engine commit", rows: 10},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := upgradeFile(t)
			putRows(t, path, "app", "app.u", manyRows(c.rows))
			stored := liveTree(t, path)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var commits atomic.Int32
			restore := bolttable.SetCopyCommitHook(func(int) error {
				commits.Add(1)
				cancel()
				if c.answer {
					return ctx.Err()
				}
				return nil
			})
			t.Cleanup(restore)
			db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
				return bolttable.Open(ctx, path, mustUpgradeFixture(t, true).s, storeOptions())
			})
			if db != nil {
				closeAtEnd(t, db)
			}
			if c.answer {
				openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, context.Canceled), "the copy's failure under ErrUpgrade")
			} else {
				openRefused(t, db, err, errors.Is(err, context.Canceled) && !errors.Is(err, bolttable.ErrUpgrade), "its context's cancellation alone")
			}
			if n := commits.Load(); n != 1 {
				t.Errorf("the copy's engine was asked to commit %d times, want once: the second commit is never asked after the context ended", n)
			}
			sameLive(t, path, "after the cancelled copy", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
				t.Errorf("the open cancelled inside its copy left %v, want its attempt retired", left)
			}
			if n := copyNumbers(t, path); len(n) != 0 {
				t.Errorf("the cancelled copy published copies %v, want none", n)
			}
			if work, err := os.ReadDir(filepath.Join(filepath.Dir(path), ".x.db.bolttable", "work")); err != nil || len(work) != 0 {
				t.Errorf("the cancelled copy left %v in work/ (%v), want its pending file discarded", work, err)
			}
			restore()
			finish(t, path)
		})
	}
	t.Run("a pending file's commit failure as the context ends", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		restore := bolttable.SetCommitPending(func(*os.File) error {
			cancel()
			return errors.Join(ctx.Err(), syscall.EIO)
		})
		t.Cleanup(restore)
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, mustUpgradeFixture(t, true).s, storeOptions())
		})
		if db != nil {
			closeAtEnd(t, db)
		}
		openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, syscall.EIO) && errors.Is(err, context.Canceled), "the copy's failure under ErrUpgrade, its causes kept")
		sameLive(t, path, "after the failed copy", stored)
		if n := copyNumbers(t, path); len(n) != 0 {
			t.Errorf("the failed copy published copies %v, want none", n)
		}
		restore()
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	t.Run("a cancellation during an earlier attempt's retirement of a quiet open", func(t *testing.T) {
		path := upgradeFile(t)
		crashedAttempt(t, path)
		stored := liveTree(t, path)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, mustUpgradeFixture(t, false).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
				if s.Kind == bolttabletest.StepRetireAttempt {
					cancel()
				}
				return nil
			}}))
		})
		if db != nil {
			closeAtEnd(t, db)
		}
		openRefused(t, db, err, errors.Is(err, context.Canceled) && !errors.Is(err, bolttable.ErrUpgrade), "its context's cancellation before admission")
		sameLive(t, path, "after the cancelled quiet open", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
			t.Errorf("the cancelled quiet open left %v, want the earlier attempt retired: no context stops step 2", left)
		}
		if got := retiredAttempts(t, path); !maps.EqualFunc(got, map[uint64][]string{1: {"staging"}}, slices.Equal) {
			t.Errorf("the retired area holds %v, want the earlier attempt's staging moved in whole", got)
		}
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	t.Run("a cancellation at the copy after staging", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, mustUpgradeFixture(t, true).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
				if s.Kind == bolttabletest.StepCopy {
					cancel()
				}
				return nil
			}}))
		})
		if db != nil {
			closeAtEnd(t, db)
		}
		openRefused(t, db, err, errors.Is(err, context.Canceled) && !errors.Is(err, bolttable.ErrUpgrade), "its context's cancellation alone")
		sameLive(t, path, "after the cancelled copy", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
			t.Errorf("the open cancelled at its copy left %v, want its attempt retired", left)
		}
		if got := retiredAttempts(t, path); !maps.EqualFunc(got, map[uint64][]string{1: {"staging"}}, slices.Equal) {
			t.Errorf("the retired area holds %v, want the committed staging moved in whole", got)
		}
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	for _, c := range []struct {
		name  string
		fault error
		hook  bool
		want  error
	}{
		{name: "a cancellation whose retirement fails to commit", hook: true, want: bolttable.ErrCommit},
		{name: "a cancellation whose retirement crashes", fault: bolttabletest.ErrCrash, want: bolttabletest.ErrCrash},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := upgradeFile(t)
			stored := liveTree(t, path)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			lastChunk := bolttabletest.UpgradeStep{Kind: bolttabletest.StepChunk, N: (stagedRows + 9_999) / 10_000}
			var last atomic.Value
			var fired atomic.Bool
			if c.hook {
				t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
					if last.Load() == (bolttabletest.UpgradeStep{Kind: bolttabletest.StepRetireAttempt}) && fired.CompareAndSwap(false, true) {
						return syscall.ENOSPC
					}
					return commit()
				}))
			}
			db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
				return bolttable.Open(ctx, path, indexOnlyFixture(t).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
					last.Store(s)
					switch s {
					case lastChunk:
						cancel()
					case bolttabletest.UpgradeStep{Kind: bolttabletest.StepRetireAttempt}:
						return c.fault
					}
					return nil
				}}))
			})
			if db != nil {
				closeAtEnd(t, db)
			}
			openRefused(t, db, err, errors.Is(err, context.Canceled) && errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, c.want), fmt.Sprintf("its cancellation joined with the retirement's failure under ErrUpgrade (%v)", c.want))
			sameLive(t, path, "after the cancelled open", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
				t.Errorf("the open whose retirement failed left %v, want its attempt and staging for the next open", left)
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	t.Run("a cancellation whose rollback panics", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		restore := bolttable.SetRollbackPanic()
		t.Cleanup(restore)
		db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
			return bolttable.Open(ctx, path, indexOnlyFixture(t).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
				if s == (bolttabletest.UpgradeStep{Kind: bolttabletest.StepChunk, N: 2}) {
					cancel()
				}
				return nil
			}}))
		})
		restore()
		if db != nil {
			closeAtEnd(t, db)
		}
		_, panicked := errors.AsType[*bolttable.PanicError](err)
		openRefused(t, db, err, panicked && errors.Is(err, context.Canceled) && errors.Is(err, bolttable.ErrUpgrade), "its cancellation joined with the rollback's panic under ErrUpgrade")
		sameLive(t, path, "after the abandoned open", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
			t.Errorf("the open whose rollback panicked left %v, want its attempt for the next open: it writes nothing more on that engine", left)
		}
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
	errClose := fmt.Errorf("the close: %w", context.Canceled)
	for _, c := range []struct {
		name     string
		kind     bolttabletest.UpgradeStepKind
		n        int
		earlier  bool
		done     bool // the faulted commit is the commit point, so the plan is applied
		closeErr error
	}{
		{name: "an earlier attempt's retirement", kind: bolttabletest.StepRetireAttempt, earlier: true},
		{name: "a staging chunk", kind: bolttabletest.StepChunk, n: 2},
		{name: "a staging chunk, whose close fails", kind: bolttabletest.StepChunk, n: 2, closeErr: errClose},
		{name: "the commit point", kind: bolttabletest.StepCommit, done: true},
	} {
		t.Run("an unknown commit of "+c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			var last atomic.Value
			db, err := openBuilt(t, path, bolttabletest.Faults{
				Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil },
				AfterMeta: func(m bolttabletest.Commit) bool {
					return m.Library && last.Load() == bolttabletest.UpgradeStep{Kind: c.kind, N: c.n}
				},
				Close: func() error { return c.closeErr },
			})
			openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommitUnknown), "ErrCommitUnknown joined under ErrUpgrade")
			if c.closeErr != nil && (!errors.Is(err, c.closeErr) || !errors.Is(err, bolttable.ErrCloseFailed)) {
				t.Errorf("the open = %v, want the engine's failed close joined beside the upgrade's failure", err)
			}
			switch {
			case c.earlier:
				sameLive(t, path, "after the unknown retirement", stored)
				if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
					t.Errorf("the unknown retirement left %v, want its commit on disk: attempt and staging gone", left)
				}
				if got := retiredAttempts(t, path); !maps.EqualFunc(got, map[uint64][]string{1: {"staging"}}, slices.Equal) {
					t.Errorf("the retired area holds %v, want the earlier attempt's staging moved in whole", got)
				}
			case c.done:
				sameLive(t, path, "after the unknown commit point", want)
			default:
				sameLive(t, path, "after the unknown chunk", stored)
				if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
					t.Errorf("the fenced open left %v, want its attempt and staging for the next open", left)
				}
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
	t.Run("an unknown retirement that did not commit, whose close fails", func(t *testing.T) {
		path := upgradeFile(t)
		crashedAttempt(t, path)
		stored := liveTree(t, path)
		// The retirement's engine commit fails without writing, and the meta
		// check's read cannot begin, so the commit's outcome is unknown.
		var last atomic.Value
		var armed, fired atomic.Bool
		t.Cleanup(bolttable.SetBeginHook(func() error {
			if armed.Load() {
				return errors.New("the meta check's read")
			}
			return nil
		}))
		t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
			if last.Load() == (bolttabletest.UpgradeStep{Kind: bolttabletest.StepRetireAttempt}) && fired.CompareAndSwap(false, true) {
				armed.Store(true)
				return errors.New("write failed")
			}
			return commit()
		}))
		db, err := openBuilt(t, path, bolttabletest.Faults{
			Upgrade: func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil },
			Close:   func() error { return errClose },
		})
		armed.Store(false)
		openRefused(t, db, err, errors.Is(err, bolttable.ErrUpgrade) && errors.Is(err, bolttable.ErrCommitUnknown) && !errors.Is(err, bolttable.ErrCommit), "ErrCommitUnknown joined under ErrUpgrade")
		if !errors.Is(err, errClose) || !errors.Is(err, bolttable.ErrCloseFailed) {
			t.Errorf("the open = %v, want the engine's failed close joined beside the upgrade's failure", err)
		}
		sameLive(t, path, "after the unknown retirement", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
			t.Errorf("the unknown retirement that never wrote left %v, want the earlier attempt and its staging for the next open", left)
		}
		if got := retiredAttempts(t, path); len(got) != 0 {
			t.Errorf("the retired area holds %v, want nothing: the retirement never committed", got)
		}
		finish(t, path)
		sameLive(t, path, "after the next open", want)
	})
}

// killStepEnv names the step, kind:ordinal, at which the upgrade-killed
// child exits.
const killStepEnv = "BOLTTABLE_TEST_KILL_STEP"

func init() {
	childActions["upgrade-killed"] = func(path string) error {
		var kind, n int
		if _, err := fmt.Sscanf(os.Getenv(killStepEnv), "%d:%d", &kind, &n); err != nil {
			return err
		}
		f, err := newUpgradeFixture(true)
		if err != nil {
			return err
		}
		o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
			if int(s.Kind) == kind && (n == 0 || s.N == n) {
				os.Exit(3)
			}
			return nil
		}})
		db, err := bolttable.Open(context.Background(), path, f.s, o)
		if err != nil {
			return err
		}
		if _, err := bolttable.WaitRetiredDeletion(context.Background(), db); err != nil {
			return err
		}
		return errors.New("the upgrade finished before the step")
	}
}

func TestErrCrashAtEveryStep(t *testing.T) {
	want := upgradedTree(t)
	for _, c := range stepCases {
		t.Run(c.name, func(t *testing.T) {
			path := upgradeFile(t)
			if c.earlier {
				crashedAttempt(t, path)
			}
			stored := liveTree(t, path)
			db, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: at(c.kind, c.n, bolttabletest.ErrCrash)})
			if c.finished {
				if err != nil {
					t.Fatalf("the open = %v, want it to finish before the deletion stops", err)
				}
				if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); !errors.Is(err, bolttabletest.ErrCrash) {
					t.Errorf("the deletion stopped with %v, want ErrCrash", err)
				}
				closeDB(t, db)
				sameLive(t, path, "after the crashed deletion", want)
				if n, _ := retiredKeys(t, path); n == 0 {
					t.Error("the crashed deletion left no retired key")
				}
			} else {
				if !errors.Is(err, bolttabletest.ErrCrash) {
					t.Fatalf("the open = %v, want ErrCrash", err)
				}
				sameLive(t, path, "after the crash", stored)
				if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
					t.Errorf("the crash left %v, want attempt and staging as they stood: no clean-up", left)
				}
			}
			finish(t, path)
			sameLive(t, path, "after the next open", want)
		})
	}
}

func TestStagingNeverWritesLiveBuckets(t *testing.T) {
	path := upgradeFile(t)
	stored := liveTree(t, path)
	chunks := (stagedRows + 9_999) / 10_000
	for k := 1; k <= chunks; k++ {
		next := at(bolttabletest.StepChunk, k+1, bolttabletest.ErrCrash)
		if k == chunks {
			next = at(bolttabletest.StepCopy, 0, bolttabletest.ErrCrash)
		}
		if _, err := openBuilt(t, path, bolttabletest.Faults{Upgrade: next}); !errors.Is(err, bolttabletest.ErrCrash) {
			t.Fatalf("the open stopped after chunk %d answered %v, want ErrCrash", k, err)
		}
		sameLive(t, path, fmt.Sprintf("after chunk %d", k), stored)
		if got, want := stagedKeys(t, path), min(k*10_000, stagedRows); got != want {
			t.Errorf("after chunk %d staging holds %d entries, want %d", k, got, want)
		}
	}
}

// stagedKeys counts the keys under the closed store's staging bucket.
func stagedKeys(t *testing.T, path string) (n int) {
	t.Helper()
	readEngine(t, path, func(tx *bbolt.Tx) error {
		var walk func(b *bbolt.Bucket) error
		walk = func(b *bbolt.Bucket) error {
			return b.ForEach(func(k, v []byte) error {
				if v == nil {
					return walk(b.Bucket(k))
				}
				n++
				return nil
			})
		}
		if b := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("staging")); b != nil {
			return walk(b)
		}
		return nil
	})
	return n
}

func TestAddIndexToPopulatedNamespace(t *testing.T) {
	const rows = 50_000
	type work struct {
		s            *bolttable.Schema
		tasks, notes *bolttable.Table[uint64, row]
		byN          *bolttable.Index[uint64, row] // the added index, whose function names each row's key twice
	}
	declare := func(t *testing.T, built bool) work {
		t.Helper()
		w := work{s: mustSchema(t, "app")}
		ns := mustNamespace(t, w.s, "work", bolttable.NamespaceOptions{ID: "work"})
		w.tasks = mustTable(t, ns, 1, "tasks", bolttable.TableOptions{ID: "work.tasks"})
		w.notes = mustTable(t, ns, 2, "notes", bolttable.TableOptions{ID: "work.notes"})
		mustTable(t, ns, 3, "tags", bolttable.TableOptions{ID: "work.tags"})
		declareCascade(t, w.tasks, w.notes, "owns", "c1")
		declareIndex(t, w.notes, "by_n", "n1", false)
		if built {
			var err error
			w.byN, err = bolttable.DefineIndex(w.tasks, "by_n", bolttable.IndexOptions{Revision: "i1"}, func(_ uint64, v *row) ([]bolttable.Entry, error) {
				k := []byte(strconv.Itoa(v.N % 1000))
				return []bolttable.Entry{{Key: k}, {Key: k}}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		return w
	}
	path := filepath.Join(t.TempDir(), "x.db")
	stored := declare(t, false)
	db, err := bolttable.Create(t.Context(), path, stored.s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	// Notes go through the store, so the stored index of work.notes holds
	// their entries; each sits under a task's key, the cascade's prefix.
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for k := uint64(1); k <= 100; k++ {
			if err := stored.notes.Put(tx, k, &row{N: int(k)}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	putRows(t, path, "work", "work.tasks", manyRows(rows))
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		ns := tx.Bucket([]byte("work"))
		for i, id := range []string{"work.tasks", "work.notes", "work.tags"} {
			if err := ns.Bucket([]byte(id)).Bucket([]byte("r")).SetSequence(uint64(1000 * (i + 1))); err != nil {
				return err
			}
		}
		return nil
	})
	before := liveTree(t, path)
	built := declare(t, true)
	db, err = bolttable.Open(t.Context(), path, built.s, storeOptions())
	if err != nil {
		t.Fatalf("the open that adds an index to a populated namespace: %v", err)
	}
	closeAtEnd(t, db)
	if got := db.UpgradeReport().Attempt; got == 0 {
		t.Error("UpgradeReport.Attempt = 0, want the staging attempt")
	}
	view(t, db, func(r *bolttable.ReadTx) {
		seen := map[uint64]bool{}
		if err := built.byN.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) {
			if want := strconv.Itoa(int(h.RowKey % 1000)); h.RowKey < 1 || h.RowKey > rows || string(h.IndexKey) != want || h.Proj != nil || seen[h.RowKey] {
				t.Errorf("hit %q -> row %d (projection %q, seen before %v), want key %q once with no projection", h.IndexKey, h.RowKey, h.Proj, seen[h.RowKey], want)
			}
			seen[h.RowKey] = true
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(seen) != rows {
			t.Errorf("the new index names %d rows, want each of the %d once", len(seen), rows)
		}
	})
	closeDB(t, db)
	after := liveTree(t, path)
	for k, v := range before {
		if got, ok := after[k]; (!ok || got != v) && !strings.HasPrefix(k, "manifest/") {
			t.Errorf("%s changed or went: a row, another index's entry or a sequence was written", k)
		}
	}
	added := 0
	for k := range after {
		if _, ok := before[k]; ok {
			continue
		}
		switch {
		case strings.HasPrefix(k, "work/work.tasks/i:by_n/"):
			added++
		case k != "work/work.tasks/i:by_n sequence":
			t.Errorf("%s was added outside the new index's bucket", k)
		}
	}
	if added != rows {
		t.Errorf("the new index's bucket holds %d entries, want one per row, %d", added, rows)
	}
	if got, want := manifestOnFile(t, path, "work"), bolttable.EncodeManifest(built.s, "work", map[string]uint64{"work.tasks": 1, "work.notes": 1, "work.tags": 1}); string(got) != string(want) {
		t.Errorf("the work manifest = %x, want the build's, recording the new index", got)
	}
	if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
		t.Errorf("after the upgrade the library holds %v, want neither", left)
	}
}

func TestStagingSkipsDamagedRows(t *testing.T) {
	base := storedPair()
	path := createContract(t, valued(base, jsonValue[metaHold]()))
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"meta":{"x":1}}`, 2: `{"meta":`, 3: `{"meta":{"x":3}} {}`, 4: `{"meta":{"x":4}}`})
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte("app")).Bucket([]byte("app.t")).Bucket([]byte("r")).Put([]byte{1, 2, 3}, []byte(`{"meta":{"x":5}}`))
	})
	// The build changes app.t's descriptor, so the decode pass runs over the
	// rows the open stages: rows 2 and 3 are its damage, and staging also
	// meets the key that does not parse.
	s, tables := valued(base, jsonValue[metaX]()).declare(t)
	tb := tables["app.t"].(*bolttable.Table[uint64, metaX])
	ix, err := bolttable.DefineIndex(tb, "by_x", bolttable.IndexOptions{Revision: "i1"}, func(_ uint64, v *metaX) ([]bolttable.Entry, error) {
		return []bolttable.Entry{{Key: []byte(strconv.Itoa(v.Meta.X))}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	badKey, badValue := fileFingerprint(t, path, []byte{1, 2, 3}), fileFingerprint(t, path, rowKey(2))
	db, err := bolttable.Open(t.Context(), path, s, storeOptions())
	if err != nil {
		t.Fatalf("the open that stages over damaged rows: %v", err)
	}
	defer closeDB(t, db)
	damaged := db.UpgradeReport().Damaged
	if len(damaged) != 1 || damaged[0].Namespace != "app" || damaged[0].Table != "app.t" || damaged[0].Count != 3 || len(damaged[0].Keys) != 3 ||
		!slices.Contains(damaged[0].Keys, badKey) || !slices.Contains(damaged[0].Keys, badValue) {
		t.Errorf("the report's damaged rows = %+v, want one app.t entry: rows 2 and 3 and the unparsable key, once each", damaged)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		var keys []string
		if err := ix.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) {
			keys = append(keys, string(h.IndexKey))
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(keys, []string{"1", "4"}) {
			t.Errorf("the staged index holds %v, want the entries of rows 1 and 4 alone", keys)
		}
	})
}

func TestStagedIndexMovesAStrayBucketOut(t *testing.T) {
	path := upgradeFile(t)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		b, err := tx.Bucket([]byte("app")).Bucket([]byte("app.t")).CreateBucket([]byte("i:by_n"))
		if err != nil {
			return err
		}
		return b.Put([]byte("stray"), []byte("entry"))
	})
	finish(t, path)
	tree := liveTree(t, path)
	if _, ok := tree["app/app.t/i:by_n/stray"]; ok {
		t.Error("the stray entry stands in the built index")
	}
	n := 0
	for k := range tree {
		if strings.HasPrefix(k, "app/app.t/i:by_n/") {
			n++
		}
	}
	if n != stagedRows {
		t.Errorf("the built index holds %d entries, want one per row, %d", n, stagedRows)
	}
}

func TestNoAdmissionDuringUpgrade(t *testing.T) {
	path := upgradeFile(t)
	f := mustUpgradeFixture(t, true)
	staging, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	o := bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
		if s.Kind == bolttabletest.StepChunk && s.N == 1 {
			close(staging)
			<-proceed
		}
		return nil
	}})
	l, err := bolttable.NewLive(t.Context(), path, f.s, o)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, l)
	opened := make(chan error, 1)
	go func() { opened <- l.Open(t.Context()) }()
	await(t, staging, "the first staging chunk")
	var ran atomic.Bool
	for name, call := range map[string]func() error{
		"Update": func() error { return l.Update(t.Context(), func(*bolttable.Tx) error { ran.Store(true); return nil }) },
		"View": func() error {
			return l.View(t.Context(), func(*bolttable.ReadTx) error { ran.Store(true); return nil })
		},
	} {
		answered := make(chan error, 1)
		go func() { answered <- call() }()
		if _, ok := errors.AsType[*bolttable.ClosedError](await(t, answered, name+" during staging")); !ok {
			t.Errorf("%s during staging did not answer *ClosedError", name)
		}
	}
	if ran.Load() {
		t.Error("a call's function ran during staging")
	}
	release()
	if err := await(t, opened, "the Live's open"); err != nil {
		t.Fatal(err)
	}
	if err := l.Update(t.Context(), func(tx *bolttable.Tx) error { return f.t.Put(tx, stagedRows+1, &row{N: 7}) }); err != nil {
		t.Fatalf("an Update after the commit point: %v", err)
	}
	if err := l.View(t.Context(), func(r *bolttable.ReadTx) error {
		hits := 0
		if err := f.byN.Scan(r, bolttable.Exact([]byte("7")), func(bolttable.IndexHit[uint64]) (bool, error) { hits++; return true, nil }); err != nil {
			return err
		}
		if hits != 2 {
			t.Errorf("the staged index answers %d rows with N 7, want 2: the stored row and the one written after admission", hits)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestStagingRefusesAFailingIndexFunction(t *testing.T) {
	failed := errors.New("the index function failed")
	// The build adds by_n, failing with fail on one row when fail is set, and
	// a new child table of app.t with a cascade from it.
	declare := func(t *testing.T, fail error) *upgradeFixture {
		t.Helper()
		f, err := newUpgradeFixtureWith(true, func(k uint64, v *row) ([]bolttable.Entry, error) {
			if k == stagedRows/2 && fail != nil {
				return nil, fail
			}
			return rowEntries(k, v)
		})
		if err != nil {
			t.Fatal(err)
		}
		child := bolttable.Must(bolttable.DefineTable(f.ns, 3, "app.v", bolttable.Uint64Key{}, bolttable.JSON[row](bolttable.JSONOptions{Revision: "a"}), bolttable.TableOptions{ID: "app.v"}))
		declareCascade(t, f.t, child, "owns", "c1")
		return f
	}
	refusal := func(t *testing.T, path string, err, fail error) {
		t.Helper()
		ce, ok := errors.AsType[*bolttable.ContractError](err)
		if !ok {
			t.Fatalf("the open = %v, want a *ContractError", err)
		}
		if len(ce.Differences) != 1 || ce.Differences[0].Table != "app.t" || len(ce.Differences[0].Findings) != 1 ||
			ce.Differences[0].Findings[0].Reason != bolttable.FindingCallback || ce.Differences[0].Findings[0].Declaration != "index by_n (revision i1)" ||
			len(ce.Differences[0].Findings[0].Keys) != 1 || ce.Differences[0].Findings[0].Keys[0] != fileFingerprint(t, path, binary.BigEndian.AppendUint64(nil, stagedRows/2)) {
			t.Errorf("the refusal's differences = %+v, want one callback finding on app.t's index naming the failing row", ce.Differences)
		}
		if cbe, ok := errors.AsType[*bolttable.CallbackError](err); !ok || !errors.Is(cbe, fail) || cbe.Kind != bolttable.CallbackIndex {
			t.Errorf("the refusal unwraps to %v, want the index's *CallbackError wrapping its failure", cbe)
		}
	}
	published := func(t *testing.T, path string) {
		t.Helper()
		db, err := bolttable.Open(t.Context(), path, declare(t, nil).s, storeOptions())
		if err != nil {
			t.Fatalf("the open with the function fixed: %v", err)
		}
		closeDB(t, db)
		tree, n := liveTree(t, path), 0
		for k := range tree {
			if strings.HasPrefix(k, "app/app.t/i:by_n/") {
				n++
			}
		}
		if _, child := tree["app/app.v sequence"]; n != stagedRows || !child {
			t.Errorf("the open with the function fixed built %d entries and created the child %v, want %d entries and the child", n, child, stagedRows)
		}
	}
	t.Run("the retirement commits", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		var first []string
		for a := uint64(1); a <= 2; a++ {
			_, err := bolttable.Open(t.Context(), path, declare(t, failed).s, storeOptions())
			refusal(t, path, err, failed)
			if errors.Is(err, bolttable.ErrUpgrade) {
				t.Errorf("refused open %d = %v, want no ErrUpgrade: nothing failed for a storage reason", a, err)
			}
			sameLive(t, path, "after the refused open", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
				t.Errorf("refused open %d left %v, want its attempt retired", a, left)
			}
			want := map[uint64][]string{}
			for i := uint64(1); i <= a; i++ {
				want[i] = []string{"staging"}
			}
			if got := retiredAttempts(t, path); !maps.EqualFunc(got, want, slices.Equal) {
				t.Errorf("after refused open %d the retired area holds %v, want %v: each attempt's staging under its own number", a, got, want)
			}
			if got := retiredStaged(t, path); len(got) != int(a) || got[a] != 10_000 {
				t.Errorf("after refused open %d the retired staging entries are %v, want chunk 1's 10,000 under each attempt", a, got)
			}
			if first == nil {
				first = retiredIndex(t, path, 1)
			}
			for i := uint64(1); i <= a; i++ {
				if got := retiredIndex(t, path, i); len(first) != 10_000 || !slices.Equal(got, first) {
					t.Errorf("after refused open %d attempt %d's retired by_n holds %d entries, want chunk 1's %d, each the same", a, i, len(got), len(first))
				}
			}
		}
		readEngine(t, path, func(tx *bbolt.Tx) error {
			if a := tx.Bucket(bolttable.LibraryBucket).Get([]byte("attempts")); binary.BigEndian.Uint64(a) != 2 {
				t.Errorf("the attempts record after two refused opens = %x, want 2", a)
			}
			return nil
		})
		published(t, path)
	})
	errClose := errors.New("the close failed")
	another := map[string]error{"unknown commit": fmt.Errorf("another store: %w", bolttable.ErrCommitUnknown)}
	crashed := upgradeFile(t)
	_, another["crash"] = openBuilt(t, crashed, bolttabletest.Faults{Upgrade: at(bolttabletest.StepChunk, 2, bolttabletest.ErrCrash)})
	if !errors.Is(another["crash"], bolttabletest.ErrCrash) {
		t.Fatalf("the other open answered %v, want ErrCrash", another["crash"])
	}
	t.Run("the refusal's rollback panics", func(t *testing.T) {
		path := upgradeFile(t)
		stored := liveTree(t, path)
		restore := bolttable.SetRollbackPanic()
		t.Cleanup(restore)
		db, err := bolttable.Open(t.Context(), path, declare(t, failed).s, storeOptions())
		restore()
		if db != nil {
			closeAtEnd(t, db)
		}
		refusal(t, path, err, failed)
		if _, panicked := errors.AsType[*bolttable.PanicError](err); !panicked || !errors.Is(err, bolttable.ErrUpgrade) {
			t.Errorf("the open = %v, want the refusal joined with the rollback's panic under ErrUpgrade", err)
		}
		sameLive(t, path, "after the abandoned open", stored)
		if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
			t.Errorf("the abandoned open left %v, want its attempt for the next open", left)
		}
		published(t, path)
	})
	for _, name := range []string{"unknown commit", "crash"} {
		t.Run("an index function answering another open's "+name, func(t *testing.T) {
			fail := fmt.Errorf("the index function: %w", another[name])
			path := upgradeFile(t)
			_, err := bolttable.Open(t.Context(), path, declare(t, fail).s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Close: func() error { return errClose }}))
			refusal(t, path, err, fail)
			if errors.Is(err, errClose) {
				t.Errorf("the open = %v, want no close failure: the function's error decides nothing about this open's engine", err)
			}
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
				t.Errorf("the refused open left %v, want its attempt retired: only this open's own commits and crashes leave it", left)
			}
			published(t, path)
		})
	}
	for _, c := range []struct {
		name    string
		faults  func(last *atomic.Value) bolttabletest.Faults
		hook    func(last *atomic.Value, fired *atomic.Bool) func(commit func() error) error
		want    error
		retired bool // the retirement's commit is on disk
	}{
		{
			name: "the retirement's commit fails", want: bolttable.ErrCommit,
			hook: func(last *atomic.Value, fired *atomic.Bool) func(commit func() error) error {
				return func(commit func() error) error {
					if last.Load() == (bolttabletest.UpgradeStep{Kind: bolttabletest.StepRetireAttempt}) && fired.CompareAndSwap(false, true) {
						return syscall.ENOSPC
					}
					return commit()
				}
			},
		},
		{
			name: "the retirement's commit is unknown", want: bolttable.ErrCommitUnknown, retired: true,
			faults: func(last *atomic.Value) bolttabletest.Faults {
				return bolttabletest.Faults{AfterMeta: func(m bolttabletest.Commit) bool {
					return m.Library && last.Load() == bolttabletest.UpgradeStep{Kind: bolttabletest.StepRetireAttempt}
				}}
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := upgradeFile(t)
			stored := liveTree(t, path)
			var last atomic.Value
			var fired atomic.Bool
			f := bolttabletest.Faults{}
			if c.faults != nil {
				f = c.faults(&last)
			}
			f.Upgrade = func(s bolttabletest.UpgradeStep) error { last.Store(s); return nil }
			if c.hook != nil {
				t.Cleanup(bolttable.SetCommitHook(c.hook(&last, &fired)))
			}
			_, err := bolttable.Open(t.Context(), path, declare(t, failed).s, bolttabletest.WithFaults(storeOptions(), f))
			refusal(t, path, err, failed)
			if !errors.Is(err, bolttable.ErrUpgrade) || !errors.Is(err, c.want) {
				t.Errorf("the open = %v, want the refusal joined with the retirement's failure under ErrUpgrade (%v)", err, c.want)
			}
			sameLive(t, path, "after the refused open", stored)
			if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] == c.retired || left["staging"] == c.retired {
				t.Errorf("after the retirement the library holds %v, want attempt and staging %v", left, !c.retired)
			}
			wantRetired := map[uint64][]string{}
			if c.retired {
				wantRetired[1] = []string{"staging"}
			}
			if got := retiredAttempts(t, path); !maps.EqualFunc(got, wantRetired, slices.Equal) {
				t.Errorf("the retired area holds %v, want %v", got, wantRetired)
			}
			published(t, path)
		})
	}
}

func TestStagingChunksByBytes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	stored := mustUpgradeFixture(t, false)
	db, err := bolttable.Create(t.Context(), path, stored.s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	putRows(t, path, "app", "app.t", manyRows(3))
	// Row 1's projection is 9 MiB, past a chunk's 8 MiB alone, and rows 2
	// and 3 carry 5 MiB each, which two rows together pass: every row
	// stages in a chunk of its own, and the chunk of the larger row ends
	// at it, so row 2's function runs once.
	big, larger := bytes.Repeat([]byte{'p'}, 5<<20), bytes.Repeat([]byte{'p'}, 9<<20)
	var row2 atomic.Int32
	f, err := newUpgradeFixtureWith(true, func(k uint64, v *row) ([]bolttable.Entry, error) {
		if k == 1 {
			return []bolttable.Entry{{Key: []byte(strconv.Itoa(v.N)), Value: larger}}, nil
		}
		if k == 2 {
			row2.Add(1)
		}
		return []bolttable.Entry{{Key: []byte(strconv.Itoa(v.N)), Value: big}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	chunks := 0
	db, err = bolttable.Open(t.Context(), path, f.s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: func(s bolttabletest.UpgradeStep) error {
		if s.Kind == bolttabletest.StepChunk {
			chunks = s.N
		}
		return nil
	}}))
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	if chunks != 3 || row2.Load() != 1 {
		t.Errorf("staging ran %d chunks, row 2's function %d times, want 3 chunks and one run", chunks, row2.Load())
	}
	closeDB(t, db)
	// A crash before each later chunk shows what the chunks before it staged.
	for k := 1; k < 3; k++ {
		path := filepath.Join(t.TempDir(), "x.db")
		db, err := bolttable.Create(t.Context(), path, stored.s, storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		closeDB(t, db)
		putRows(t, path, "app", "app.t", manyRows(3))
		if _, err := bolttable.Open(t.Context(), path, f.s, bolttabletest.WithFaults(storeOptions(), bolttabletest.Faults{Upgrade: at(bolttabletest.StepChunk, k+1, bolttabletest.ErrCrash)})); !errors.Is(err, bolttabletest.ErrCrash) {
			t.Fatalf("the open stopped before chunk %d = %v, want ErrCrash", k+1, err)
		}
		if got := stagedKeys(t, path); got != k {
			t.Errorf("before chunk %d staging holds %d entries, want %d: one row per chunk", k+1, got, k)
		}
	}
}

func TestStagingRefusesAMissingRowsBucket(t *testing.T) {
	path := upgradeFile(t)
	crashedAttempt(t, path)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte("app")).Bucket([]byte("app.t")).DeleteBucket([]byte("r"))
	})
	stored := liveTree(t, path)
	if _, err := openBuilt(t, path, bolttabletest.Faults{}); !isCorrupt(err, bolttable.CorruptMissing) {
		t.Errorf("the open = %v, want a *CorruptError CorruptMissing", err)
	}
	sameLive(t, path, "after the refused open", stored)
	if left := libraryKeys(t, path, "attempt", "staging"); !left["attempt"] || !left["staging"] {
		t.Errorf("the refused open left %v, want the earlier attempt untouched: the plan refuses before any write", left)
	}
	t.Run("a read-only open serves the other tables", func(t *testing.T) {
		f := indexOnlyFixture(t)
		ro, err := bolttable.OpenReadOnly(t.Context(), path, f.s, bolttable.ReadOptions{})
		if err != nil {
			t.Fatalf("OpenReadOnly = %v, want it to serve: only a writable open stages app.t", err)
		}
		closeAtEnd(t, ro)
		if err := ro.View(t.Context(), func(r *bolttable.ReadTx) error {
			if v, found, err := f.u.Get(r, 1); err != nil || !found || v.N != 1 {
				return fmt.Errorf("app.u's row 1 = %v, %v, %v, want {N: 1}", v, found, err)
			}
			return nil
		}); err != nil {
			t.Error(err)
		}
	})
	t.Run("a clear that takes the damaged table out of staging", func(t *testing.T) {
		s := bolttable.Must(bolttable.NewSchema("app"))
		ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app", Clearable: true}))
		tt := bolttable.Must(bolttable.DefineTable(ns, 1, "app.t", bolttable.Uint64Key{}, bolttable.JSON[row](bolttable.JSONOptions{Revision: "b"}), bolttable.TableOptions{ID: "app.t"}))
		bolttable.Must(bolttable.DefineTable(ns, 2, "app.u", bolttable.Uint64Key{}, bolttable.JSON[row](bolttable.JSONOptions{Revision: "a"}), bolttable.TableOptions{ID: "app.u"}))
		bolttable.Must(bolttable.DefineIndex(tt, "by_n", bolttable.IndexOptions{Revision: "i1"}, rowEntries))
		db, err := bolttable.Open(t.Context(), path, s, storeOptions())
		if err != nil {
			t.Fatalf("Open = %v, want app.t cleared, so nothing reads its rows", err)
		}
		closeDB(t, db)
		if n := tableKeys(t, path, "app", "app.t"); n != 0 {
			t.Errorf("the cleared app.t holds %d keys, want none", n)
		}
	})
}
