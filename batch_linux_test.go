package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	childActions["batch-commit-past-fsize"] = func(path string) error { return batchCommitPastFileSizeLimit(path, false) }
	childActions["batch-commit-past-fsize-rerun"] = func(path string) error { return batchCommitPastFileSizeLimit(path, true) }
	diagnosticsCases = append(diagnosticsCases, diagnosticsCase{name: "Batch member panic hidden by its solo run", run: batchPanicDiagnostics})
}

var errMemberFails = errors.New("member fails")

// loggedStore opens a fresh store of the tests' store schema whose lines
// go to the returned recorder.
func loggedStore(t *testing.T) (*bolttable.DB, *recorder) {
	t.Helper()
	path := newStore(t)
	s, err := newStoreSchema()
	if err != nil {
		t.Fatal(err)
	}
	rec, l := newRecorder()
	o := storeOptions()
	o.Logger = l
	db, err := bolttable.Open(t.Context(), path, s, o)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	return db, rec
}

// countCommits counts the engine Commit calls until the test ends.
func countCommits(t *testing.T) *atomic.Int32 {
	t.Helper()
	n := new(atomic.Int32)
	t.Cleanup(bolttable.SetCommitHook(func(commit func() error) error {
		n.Add(1)
		return commit()
	}))
	return n
}

// countBegins counts the engine write transactions writers begin until
// the test ends.
func countBegins(t *testing.T) *atomic.Int32 {
	t.Helper()
	n := new(atomic.Int32)
	t.Cleanup(bolttable.SetTxIDRecorder(func(int) { n.Add(1) }))
	return n
}

// goPanicking runs a Batch call on its own goroutine and answers the
// value it panicked with, or its error when it returned.
func goPanicking(ctx context.Context, db *bolttable.DB, fn func(*bolttable.Tx) error) <-chan any {
	ch := make(chan any, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				ch <- v
			}
		}()
		ch <- db.Batch(ctx, fn)
	}()
	return ch
}

// panicked answers the records of event bolttable.callback.panicked.
func panicked(rec *recorder) []map[string]string {
	var out []map[string]string
	for _, r := range rec.all() {
		if r.Message != "bolttable.callback.panicked" {
			continue
		}
		m := map[string]string{}
		for k, v := range attrs(r) {
			m[k] = v.String()
		}
		out = append(out, m)
	}
	return out
}

func TestBatchFailingMemberRerunsAlone(t *testing.T) {
	for _, solo := range []error{errMemberFails, nil} {
		t.Run(fmt.Sprintf("solo run answers %v", solo), func(t *testing.T) {
			t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
			db := openStore(t, newStore(t))
			commits := countCommits(t)
			runs := 0
			got := joinInOrder(t, db, nil,
				func(tx *bolttable.Tx) error { return put(tx, "a") },
				func(tx *bolttable.Tx) error {
					runs++
					if runs == 1 {
						return errMemberFails
					}
					if err := put(tx, "b"); err != nil {
						return err
					}
					return solo
				},
				func(tx *bolttable.Tx) error { return put(tx, "c") })
			for i, want := range []error{nil, solo, nil} {
				if err := await(t, got[i], "a member"); !errors.Is(err, want) || (want == nil) != (err == nil) {
					t.Errorf("member %d = %v, want %v", i, err, want)
				}
			}
			if !stored(t, db, "a") || !stored(t, db, "c") || stored(t, db, "b") != (solo == nil) {
				t.Errorf("stored a %v, b %v, c %v", stored(t, db, "a"), stored(t, db, "b"), stored(t, db, "c"))
			}
			want := int32(1)
			if solo == nil {
				want = 2
			}
			if n := commits.Load(); n != want {
				t.Errorf("%d engine commits, want %d: one for the group's two, one per committing solo run", n, want)
			}
			if runs != 2 {
				t.Errorf("the failing member ran %d times, want its group run and its solo run", runs)
			}
		})
	}
}

// lastRunArm is one arm of TestBatchOnlyLastRunSurvives: write runs in
// the member's run number run, and check reads what committed, which
// must be last's. A unit that adds an effect a run leaves appends its arm
// from its own test file's init function.
type lastRunArm struct {
	write func(tx *bolttable.Tx, run int) error
	check func(t *testing.T, db *bolttable.DB, last int)
	name  string
}

var lastRunArms = []lastRunArm{
	{name: "the run's write", write: func(tx *bolttable.Tx, run int) error {
		return bolttable.TxPut(tx, []byte("k"), []byte{byte(run)})
	}, check: func(t *testing.T, db *bolttable.DB, last int) {
		var v []byte
		view(t, db, func(r *bolttable.ReadTx) { v, _ = bolttable.TxGet(r, []byte("k")) })
		if len(v) != 1 || int(v[0]) != last {
			t.Errorf("the stored write is run %v's, want run %d's", v, last)
		}
	}},
}

func TestBatchOnlyLastRunSurvives(t *testing.T) {
	for _, arm := range lastRunArms {
		t.Run(arm.name, func(t *testing.T) {
			t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
			db := openStore(t, newStore(t))
			run := 0
			sibling := 0
			got := joinInOrder(t, db, nil,
				func(tx *bolttable.Tx) error {
					run++
					return arm.write(tx, run)
				},
				func(*bolttable.Tx) error {
					sibling++
					if sibling == 1 {
						return errMemberFails
					}
					return nil
				})
			if err := await(t, got[0], "the member"); err != nil {
				t.Fatalf("the member = %v, want nil", err)
			}
			_ = await(t, got[1], "the sibling")
			if run != 2 {
				t.Fatalf("the member ran %d times, want two group runs", run)
			}
			arm.check(t, db, run)
		})
	}
}

func TestBatchRunsAreBounded(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(5, time.Hour))
	db := openStore(t, newStore(t))
	begins, commits := countBegins(t), countCommits(t)
	var runs [5]int
	var fns []func(*bolttable.Tx) error
	for i := range 5 {
		fns = append(fns, func(tx *bolttable.Tx) error {
			runs[i]++
			if i == 1 || i == 3 {
				return errMemberFails
			}
			return put(tx, fmt.Sprint(i))
		})
	}
	got := joinInOrder(t, db, nil, fns...)
	for i, ch := range got {
		err := await(t, ch, "a member")
		if failing := i == 1 || i == 3; failing != errors.Is(err, errMemberFails) {
			t.Errorf("member %d = %v", i, err)
		}
	}
	if n := begins.Load(); n != 5 {
		t.Errorf("%d engine transactions, want f + 1 = 3 group runs and 2 solo runs", n)
	}
	if n := commits.Load(); n != 1 {
		t.Errorf("%d engine commits, want the group's one", n)
	}
	for i, want := range []int{3, 2, 2, 2, 1} {
		if runs[i] != want {
			t.Errorf("member %d ran %d times, want %d", i, runs[i], want)
		}
	}
}

const memberPanicValue = "member panic value"

func panickingMember(*bolttable.Tx) error { panic(memberPanicValue) }

func TestBatchPanicRerunsAloneAndReachesCaller(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	db, rec := loggedStore(t)
	before := bolttable.FormingMembers(db)
	a := goBatch(t.Context(), db, func(tx *bolttable.Tx) error { return put(tx, "a") })
	eventually(t, "a joining", func() bool { return bolttable.FormingMembers(db) != before })
	p := goPanicking(t.Context(), db, panickingMember)
	eventually(t, "the panicking member joining", func() bool { return bolttable.FormingMembers(db) == before+2 })
	c := goBatch(t.Context(), db, func(tx *bolttable.Tx) error { return put(tx, "c") })
	if err := await(t, a, "a"); err != nil {
		t.Errorf("a = %v", err)
	}
	if err := await(t, c, "c"); err != nil {
		t.Errorf("c = %v", err)
	}
	if v := await(t, p, "the panicking member's answer"); v != memberPanicValue {
		t.Errorf("the panicking member's caller got %v, want its panic", v)
	}
	if !stored(t, db, "a") || !stored(t, db, "c") {
		t.Error("the siblings did not commit")
	}
	wantOnePanicLine(t, rec, "panickingMember")
}

// wantOnePanicLine checks the recorder holds one callback.panicked line
// for a Batch member whose trace starts at fn, with no panic value.
func wantOnePanicLine(t *testing.T, rec *recorder, fn string) {
	t.Helper()
	lines := panicked(rec)
	if len(lines) != 1 {
		t.Fatalf("%d callback.panicked lines, want one: %v", len(lines), lines)
	}
	l := lines[0]
	first, _, _ := strings.Cut(l["trace"], "\n")
	if !strings.HasPrefix(first, pkgPath+"."+fn) {
		t.Errorf("trace starts %q, want the panicking function %s", first, fn)
	}
	if l["code"] != "batch" || l["rev"] != "0" || l["label"] != "" {
		t.Errorf("line %v, want code batch, rev 0 and no label", l)
	}
	for k, v := range l {
		if strings.Contains(v, memberPanicValue) || strings.Contains(v, "goroutine ") {
			t.Errorf("attribute %s carries the panic's value or stack: %q", k, v)
		}
	}
}

func TestBatchPanicOnceThenSucceeds(t *testing.T) {
	db, rec := loggedStore(t)
	runs := 0
	err := db.Batch(t.Context(), func(tx *bolttable.Tx) error {
		runs++
		if runs == 1 {
			panickingMember(tx)
		}
		return put(tx, "a")
	})
	if err != nil || runs != 2 {
		t.Fatalf("Batch = %v after %d runs, want nil after its solo run", err, runs)
	}
	if !stored(t, db, "a") {
		t.Error("the solo run's write did not commit")
	}
	wantOnePanicLine(t, rec, "panickingMember")
}

func TestBatchContextEndsDuringRun(t *testing.T) {
	t.Run("cancelled inside its own fn", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		db := openStore(t, newStore(t))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		runs := 0
		got := joinInOrder(t, db, []context.Context{ctx, nil},
			func(tx *bolttable.Tx) error {
				runs++
				cancel()
				return put(tx, "a")
			},
			func(tx *bolttable.Tx) error { return put(tx, "b") })
		if err := await(t, got[0], "the cancelled member"); !errors.Is(err, context.Canceled) {
			t.Errorf("the cancelled member = %v, want context.Canceled", err)
		}
		if err := await(t, got[1], "the sibling"); err != nil {
			t.Errorf("the sibling = %v", err)
		}
		if runs != 1 || stored(t, db, "a") || !stored(t, db, "b") {
			t.Errorf("runs %d, stored a %v, b %v; want one run, only the sibling's key", runs, stored(t, db, "a"), stored(t, db, "b"))
		}
	})
	t.Run("cancelled by a later member after its finish step", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		db := openStore(t, newStore(t))
		begins, commits := countBegins(t), countCommits(t)
		ctxA, cancelA := context.WithCancel(t.Context())
		defer cancelA()
		runsA := 0
		got := joinInOrder(t, db, []context.Context{ctxA, nil},
			func(tx *bolttable.Tx) error {
				runsA++
				return put(tx, "a")
			},
			func(tx *bolttable.Tx) error {
				cancelA()
				return put(tx, "b")
			})
		if err := await(t, got[0], "A"); !errors.Is(err, context.Canceled) {
			t.Errorf("A = %v, want context.Canceled", err)
		}
		if err := await(t, got[1], "B"); err != nil {
			t.Errorf("B = %v", err)
		}
		if runsA != 1 || stored(t, db, "a") || !stored(t, db, "b") {
			t.Errorf("A ran %d times, stored a %v, b %v; want one run and only B's key", runsA, stored(t, db, "a"), stored(t, db, "b"))
		}
		if b, c := begins.Load(), commits.Load(); b != 2 || c != 1 {
			t.Errorf("%d engine transactions and %d commits, want the cutoff's rollback and one committed rerun", b, c)
		}
	})
	t.Run("cancelled before its own fn runs", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		db := openStore(t, newStore(t))
		begins := countBegins(t)
		ctxB, cancelB := context.WithCancel(t.Context())
		defer cancelB()
		var runs [3]int
		got := joinInOrder(t, db, []context.Context{nil, ctxB, nil},
			func(tx *bolttable.Tx) error {
				runs[0]++
				cancelB()
				return put(tx, "a")
			},
			func(tx *bolttable.Tx) error {
				runs[1]++
				return put(tx, "b")
			},
			func(tx *bolttable.Tx) error {
				runs[2]++
				return put(tx, "c")
			})
		for i, want := range []error{nil, context.Canceled, nil} {
			if err := await(t, got[i], "a member"); !errors.Is(err, want) || (want == nil) != (err == nil) {
				t.Errorf("member %d = %v, want %v", i, err, want)
			}
		}
		if runs != [3]int{1, 0, 1} {
			t.Errorf("runs %v, want each sibling once and the cancelled member never", runs)
		}
		if n := begins.Load(); n != 1 {
			t.Errorf("%d engine transactions, want one with no rollback", n)
		}
	})
}

func TestBatchConditionalWritesDecideAgain(t *testing.T) {
	t.Run("the cutoff removes the inserting member", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		ctxA, cancelA := context.WithCancel(t.Context())
		defer cancelA()
		var seen []error
		got := joinInOrder(t, f.db, []context.Context{ctxA, nil},
			func(tx *bolttable.Tx) error { return f.users.Insert(tx, 7, &user{Name: "a"}) },
			func(tx *bolttable.Tx) error {
				err := f.users.UpdateExisting(tx, 7, &user{Name: "b"})
				seen = append(seen, err)
				cancelA()
				return err
			})
		if err := await(t, got[0], "A"); !errors.Is(err, context.Canceled) {
			t.Errorf("A = %v, want context.Canceled", err)
		}
		if err := await(t, got[1], "B"); !errors.Is(err, bolttable.ErrNotFound) {
			t.Errorf("B = %v, want ErrNotFound", err)
		}
		if len(seen) != 3 || seen[0] != nil || !errors.Is(seen[1], bolttable.ErrNotFound) || !errors.Is(seen[2], bolttable.ErrNotFound) {
			t.Errorf("B's UpdateExisting answered %v, want nil over A's insert, then ErrNotFound in the rerun and the solo run", seen)
		}
		if _, ok := storedUser(t, f, 7); ok {
			t.Error("row 7 is stored")
		}
	})
	t.Run("two Inserts of one key", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		got := joinInOrder(t, f.db, nil,
			func(tx *bolttable.Tx) error { return f.users.Insert(tx, 7, &user{Name: "first"}) },
			func(tx *bolttable.Tx) error { return f.users.Insert(tx, 7, &user{Name: "second"}) })
		if err := await(t, got[0], "the first"); err != nil {
			t.Errorf("the first Insert = %v", err)
		}
		if err := await(t, got[1], "the second"); !errors.Is(err, bolttable.ErrExists) {
			t.Errorf("the second Insert = %v, want ErrExists", err)
		}
		if v, _ := storedUser(t, f, 7); v.Name != "first" {
			t.Errorf("row 7 = %+v, want the first Insert's", v)
		}
	})
}

// batchCommitPastFileSizeLimit runs in a child process: with RLIMIT_FSIZE
// at the data file's size, a group of three Batch calls whose commit grows
// the file past it, and with rerun a fourth that fails its first run and
// writes one small row in its solo run, once the limit is lifted. It
// prints each member's run count and answer.
func batchCommitPastFileSizeLimit(path string, rerun bool) error {
	ctx := context.Background()
	by, err := strconv.ParseInt(os.Getenv(answerByEnv), 10, 64)
	if err != nil {
		return err
	}
	s, err := newStoreSchema()
	if err != nil {
		return err
	}
	db, err := bolttable.Open(ctx, path, s, storeOptions())
	if err != nil {
		return err
	}
	n := 3
	if rerun {
		n = 4
	}
	restore := bolttable.SetBatchBounds(n, time.Hour)
	defer restore()
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	signal.Ignore(syscall.SIGXFSZ)
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
		return err
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: uint64(fi.Size()), Max: limit.Max}); err != nil {
		return err
	}
	runs := make([]atomic.Int32, n)
	fns := make([]func(*bolttable.Tx) error, n)
	for i := range 3 {
		fns[i] = func(tx *bolttable.Tx) error {
			runs[i].Add(1)
			return bolttable.TxPut(tx, fmt.Appendf(nil, "big%d", i), make([]byte, fi.Size()+1<<20))
		}
	}
	if rerun {
		fns[3] = func(tx *bolttable.Tx) error {
			if runs[3].Add(1) == 1 {
				return errMemberFails
			}
			if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limit); err != nil {
				return err
			}
			return bolttable.TxPut(tx, []byte("small"), []byte("v"))
		}
	}
	answers := make([]chan error, n)
	deadline := time.Unix(0, by)
	// Out at once on a missed deadline: the deferred restore could race a
	// member still running.
	missed := func(what string, i int) {
		_, _ = fmt.Fprintf(os.Stderr, "member %d never %s\n", i, what)
		os.Exit(1)
	}
	for i, fn := range fns {
		before := bolttable.FormingMembers(db)
		answers[i] = make(chan error, 1)
		go func() { answers[i] <- db.Batch(ctx, fn) }()
		for bolttable.FormingMembers(db) == before && i < n-1 {
			if time.Now().After(deadline) {
				missed("joined", i)
			}
			time.Sleep(time.Millisecond)
		}
	}
	for i, ch := range answers {
		var err error
		select {
		case err = <-ch:
		case <-time.After(time.Until(deadline)):
			missed("answered", i)
		}
		fmt.Printf("member %d runs %d err %v commit %v unknown %v\n", i, runs[i].Load(), err != nil, errors.Is(err, bolttable.ErrCommit), errors.Is(err, bolttable.ErrCommitUnknown))
	}
	closeCtx, cancel := context.WithTimeout(ctx, watchdog)
	defer cancel()
	if err := db.Close(closeCtx); err != nil {
		return err
	}
	holdUntilStdinCloses()
	return nil
}

func TestBatchCommitFailureIsNotRerun(t *testing.T) {
	for _, c := range []struct {
		action string
		runs   int
		rerun  bool
	}{{"batch-commit-past-fsize", 1, false}, {"batch-commit-past-fsize-rerun", 2, true}} {
		t.Run(c.action, func(t *testing.T) {
			path := newStore(t)
			ctx := watchContext(t)
			end, _ := ctx.Deadline()
			cmd := exec.CommandContext(ctx, os.Args[0])
			// Half the watchdog before the parent's deadline, so the parent
			// reads the child's diagnostic before that deadline kills it.
			cmd.Env = append(os.Environ(), childEnv+"="+c.action, childEnv+"_PATH="+path, answerByEnv+"="+strconv.FormatInt(end.Add(-watchdog/2).UnixNano(), 10))
			cmd.Stdin = strings.NewReader("")
			out, err := cmd.Output()
			if err != nil {
				var stderr []byte
				if ee, ok := errors.AsType[*exec.ExitError](err); ok {
					stderr = ee.Stderr
				}
				t.Fatalf("child: %v: %s%s", err, out, stderr)
			}
			for i := range 3 {
				want := fmt.Sprintf("member %d runs %d err true commit true unknown false", i, c.runs)
				if line := lineStarting(string(out), fmt.Sprintf("member %d ", i)); line != want {
					t.Errorf("%q, want %q: ErrCommit and no run after the failed commit", line, want)
				}
			}
			if line := lineStarting(string(out), "member 3 "); c.rerun && line != "member 3 runs 2 err false commit false unknown false" {
				t.Errorf("the member that failed its first run: %q, want its solo run's nil", line)
			}
		})
	}
}

// answerByEnv carries the time, in Unix nanoseconds, by which the
// file-limit child's Batch members must have joined their group and
// answered.
const answerByEnv = childEnv + "_ANSWER_BY"

// lineStarting answers the line of out that starts with prefix.
func lineStarting(out, prefix string) string {
	for l := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(l, prefix) {
			return l
		}
	}
	return ""
}

func TestBatchAllMembersFailDoesNotCommit(t *testing.T) {
	t.Run("one member", func(t *testing.T) {
		db := openStore(t, newStore(t))
		before := servedID(t, db)
		fired := 0
		t.Cleanup(bolttable.SetCommitHook(func(func() error) error { fired++; return errMemberFails }))
		if err := db.Batch(t.Context(), func(*bolttable.Tx) error { return errMemberFails }); !errors.Is(err, errMemberFails) {
			t.Errorf("Batch = %v, want its own error", err)
		}
		if fired != 0 || servedID(t, db) != before {
			t.Errorf("the commit hook fired %d times, served ID %d (was %d); want no commit", fired, servedID(t, db), before)
		}
	})
	t.Run("three members", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		f := seeded(t)
		before := servedID(t, f.db)
		var fired atomic.Int32
		t.Cleanup(bolttable.SetCommitHook(func(func() error) error { fired.Add(1); return errMemberFails }))
		b := bolttable.FormingMembers(f.db)
		e := goBatch(t.Context(), f.db, func(*bolttable.Tx) error { return errMemberFails })
		eventually(t, "the erring member", func() bool { return bolttable.FormingMembers(f.db) == b+1 })
		x := goBatch(t.Context(), f.db, func(tx *bolttable.Tx) error { return f.users.Insert(tx, 1, &user{Name: "x"}) })
		eventually(t, "the inserting member", func() bool { return bolttable.FormingMembers(f.db) == b+2 })
		p := goPanicking(t.Context(), f.db, panickingMember)
		if err := await(t, e, "the erring member"); !errors.Is(err, errMemberFails) {
			t.Errorf("the erring member = %v", err)
		}
		if err := await(t, x, "the inserting member"); !errors.Is(err, bolttable.ErrExists) {
			t.Errorf("the inserting member = %v, want ErrExists", err)
		}
		if v := await(t, p, "the panicking member's answer"); v != memberPanicValue {
			t.Errorf("the panicking member = %v, want its panic", v)
		}
		if fired.Load() != 0 || servedID(t, f.db) != before {
			t.Errorf("the commit hook fired %d times, served ID %d (was %d); want no commit", fired.Load(), servedID(t, f.db), before)
		}
	})
}

// wantRolledBack fails the test unless err answers a member of an attempt
// whose rollback panicked, with extra the member's other panic values.
func wantRolledBack(t *testing.T, what string, err error, extra ...any) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrWriteFenced) || errors.Is(err, errMemberFails) || errors.Is(err, bolttable.ErrExists) ||
		!sameValues(panicValues(err), append(extra, any("engine rollback"))) {
		t.Errorf("%s = %v, want ErrCommit joined with the rollback's *PanicError", what, err)
	}
}

func TestBatchRollbackPanicEndsTheAttempt(t *testing.T) {
	t.Run("a failed member and the member left", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := seeded(t)
		restore := sync.OnceFunc(bolttable.SetRollbackPanicFirst())
		t.Cleanup(restore)
		var runs atomic.Int32
		b := bolttable.FormingMembers(f.db)
		e := goBatch(t.Context(), f.db, func(*bolttable.Tx) error { runs.Add(1); return errMemberFails })
		eventually(t, "the erring member", func() bool { return bolttable.FormingMembers(f.db) == b+1 })
		x := goBatch(t.Context(), f.db, func(tx *bolttable.Tx) error { runs.Add(1); return f.users.Insert(tx, 9, &user{Name: "x"}) })
		wantRolledBack(t, "the erring member", await(t, e, "the erring member"))
		wantRolledBack(t, "the member left", await(t, x, "the member left"))
		if n := runs.Load(); n != 1 {
			t.Errorf("the members ran %d times, want 1: no rerun and no solo run", n)
		}
		wantFenced(t, "the next Update", f.db.Update(t.Context(), func(tx *bolttable.Tx) error { return f.users.Insert(tx, 9, &user{Name: "y"}) }))
		if err := f.db.Close(closeContext(t)); !errors.Is(err, bolttable.ErrWriteFenced) || !errors.Is(err, bolttable.ErrCloseFailed) {
			t.Errorf("Close = %v, want the fence joined with ErrCloseFailed", err)
		}
		restore()
	})
	t.Run("a member refused by an earlier member's staged write", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		restore := sync.OnceFunc(bolttable.SetRollbackPanicFirst())
		t.Cleanup(restore)
		var refused error
		got := joinInOrder(t, f.db, []context.Context{nil, nil},
			func(tx *bolttable.Tx) error { return f.users.Insert(tx, 9, &user{Name: "first"}) },
			func(tx *bolttable.Tx) error { refused = f.users.Insert(tx, 9, &user{Name: "second"}); return refused })
		wantRolledBack(t, "the member that staged the row", await(t, got[0], "the first member"))
		err := await(t, got[1], "the refused member")
		if !errors.Is(refused, bolttable.ErrExists) {
			t.Fatalf("the second Insert = %v, want ErrExists", refused)
		}
		wantRolledBack(t, "the refused member", err)
		restore()
	})
	t.Run("a poisoned member whose context ended", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		restore := sync.OnceFunc(bolttable.SetRollbackPanicFirst())
		t.Cleanup(restore)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var fault error
		got := joinInOrder(t, f.db, []context.Context{ctx, nil},
			func(tx *bolttable.Tx) error {
				fault = f.users.Put(tx, 1, nil)
				cancel()
				return &memberRefusal{}
			},
			func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
		err := await(t, got[0], "the poisoned member")
		if _, refused := errors.AsType[*memberRefusal](err); fault == nil || refused || !errors.Is(err, context.Canceled) || errors.Is(err, fault) ||
			!slices.Equal(panicValues(err), []any{"engine rollback"}) {
			t.Errorf("the poisoned member = %v, want ctx.Err() joined with the rollback's *PanicError, not its fault %v or its refusal", err, fault)
		}
		wantRolledBack(t, "the member left", await(t, got[1], "the member left"))
		restore()
	})
	t.Run("a member whose fn panicked", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(1, time.Hour))
		db := openStore(t, newStore(t))
		restore := sync.OnceFunc(bolttable.SetRollbackPanicFirst())
		t.Cleanup(restore)
		runs := 0
		err := db.Batch(t.Context(), func(*bolttable.Tx) error { runs++; panic("member") })
		wantRolledBack(t, "the member", err, "member")
		if runs != 1 {
			t.Errorf("the member ran %d times, want no solo run", runs)
		}
		restore()
	})
	t.Run("a member whose fn panicked after its context ended", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(1, time.Hour))
		db := openStore(t, newStore(t))
		restore := sync.OnceFunc(bolttable.SetRollbackPanicFirst())
		t.Cleanup(restore)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := db.Batch(ctx, func(*bolttable.Tx) error { cancel(); panic("member") })
		if !errors.Is(err, context.Canceled) || errors.Is(err, bolttable.ErrCommit) || !slices.Equal(panicValues(err), []any{"engine rollback"}) {
			t.Errorf("the member = %v, want ctx.Err() joined with the rollback's *PanicError alone", err)
		}
		restore()
	})
	t.Run("a member that called Goexit and its siblings", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
		db := openStore(t, newStore(t))
		restore := sync.OnceFunc(bolttable.SetRollbackPanicFirst())
		t.Cleanup(restore)
		var runs atomic.Int32
		got := joinInOrder(t, db, nil,
			func(tx *bolttable.Tx) error { runs.Add(1); return put(tx, "a") },
			func(*bolttable.Tx) error { runs.Add(1); runtime.Goexit(); return nil },
			func(tx *bolttable.Tx) error { runs.Add(1); return put(tx, "c") })
		err := await(t, got[1], "the member that called Goexit")
		if pe, ok := errors.AsType[*bolttable.PanicError](err); !ok || errors.Is(err, bolttable.ErrCommit) || !sameValues(panicValues(err), []any{bolttable.Goexit{}, "engine rollback"}) {
			t.Errorf("the leaving member = %v (%v), want its Goexit's *PanicError joined with the rollback's", err, pe)
		}
		wantRolledBack(t, "the sibling that ran", await(t, got[0], "the sibling that ran"))
		wantRolledBack(t, "the sibling that never ran", await(t, got[2], "the sibling that never ran"))
		if n := runs.Load(); n != 2 {
			t.Errorf("the members ran %d times, want 2: no rerun and no solo run", n)
		}
		restore()
	})
	t.Run("a stamp write that failed", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		db := openStore(t, newStore(t))
		faultAt(t, "stamp")
		restore := sync.OnceFunc(bolttable.SetRollbackPanicWith("engine rollback"))
		t.Cleanup(restore)
		for i, ch := range joinInOrder(t, db, nil, stampedPut("a"), stampedPut("b")) {
			err := await(t, ch, "a member")
			if !errors.Is(err, bolttable.ErrReadFault) || errors.Is(err, bolttable.ErrWriteFenced) || !slices.Equal(panicValues(err), []any{"engine rollback"}) {
				t.Errorf("member %d = %v, want the stamp's ErrReadFault joined once with the rollback's *PanicError", i, err)
			}
		}
		restore()
	})
	t.Run("a commit the engine may have finished", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		db := openStore(t, newStore(t))
		var lost atomic.Bool
		t.Cleanup(bolttable.SetBeginHook(func() error {
			if lost.Load() {
				return errors.New("the meta check's read failed")
			}
			return nil
		}))
		restoreCommit := bolttable.SetCommitHook(func(func() error) error { lost.Store(true); panic("engine") })
		restoreRollback := bolttable.SetRollbackPanicWith("engine rollback")
		restore := sync.OnceFunc(func() { restoreRollback(); restoreCommit(); lost.Store(false) })
		t.Cleanup(restore)
		got := joinInOrder(t, db, []context.Context{nil, nil},
			func(tx *bolttable.Tx) error { return put(tx, "a") },
			func(tx *bolttable.Tx) error { return put(tx, "b") })
		for i, ch := range got {
			err := await(t, ch, "a member")
			wantUnknown(t, fmt.Sprintf("member %d", i), err)
			if vs := panicValues(err); !sameValues(vs, []any{"engine", "engine rollback"}) {
				t.Errorf("member %d's panics = %v, want the engine's and the rollback's once each", i, vs)
			}
		}
		restore()
	})
}

func TestBatchPoisonedMemberWithEndedContext(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
	f := newFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runs := 0
	var fault error
	got := joinInOrder(t, f.db, []context.Context{ctx, nil},
		func(tx *bolttable.Tx) error {
			runs++
			fault = f.users.Put(tx, 1, nil)
			cancel()
			return nil
		},
		func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
	if err := await(t, got[0], "the poisoned member"); err != fault || errors.Is(err, context.Canceled) { //nolint:errorlint // the poisoning answer is the fault
		t.Errorf("the poisoned member = %v, want its fault %v", err, fault)
	}
	if err := await(t, got[1], "the sibling"); err != nil {
		t.Errorf("the sibling = %v", err)
	}
	if runs != 1 {
		t.Errorf("the poisoned member ran %d times, want no solo run", runs)
	}
	if _, ok := storedUser(t, f, 2); !ok {
		t.Error("the sibling's write did not commit")
	}
}

func batchPanicDiagnostics(t *testing.T) ([]error, []string) {
	db, rec := loggedStore(t)
	runs := 0
	err := db.Batch(t.Context(), func(tx *bolttable.Tx) error {
		runs++
		if runs == 1 {
			panic("row " + storedMarker)
		}
		return put(tx, "a")
	})
	if err != nil {
		t.Errorf("Batch = %v, want its solo run's nil", err)
	}
	lines := panicked(rec)
	if len(lines) != 1 {
		t.Errorf("%d callback.panicked lines, want one", len(lines))
	}
	var logged []string
	for _, l := range lines {
		for _, v := range l {
			logged = append(logged, v)
		}
	}
	return nil, logged
}

// memberRefusal is an app's typed refusal, which an answer about the store
// must never carry.
type memberRefusal struct{}

func (*memberRefusal) Error() string { return "the member refuses" }

// stampedPut puts key in a run that issues a commit stamp.
func stampedPut(key string) func(*bolttable.Tx) error {
	return withOp(func(tx *bolttable.Tx) error {
		if _, err := tx.Stamp(); err != nil {
			return err
		}
		return put(tx, key)
	})
}

func TestBatchRunnerExitAnswersItsMembers(t *testing.T) {
	t.Run("a runner that ends its goroutine as it starts", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		var once sync.Once
		var exited atomic.Bool
		t.Cleanup(bolttable.SetRunnerHook(func() { once.Do(func() { exited.Store(true); runtime.Goexit() }) }))
		got := joinInOrder(t, f.db, nil,
			func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "a"}) },
			func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
		for i, ch := range got {
			if err := await(t, ch, "a member of the exited runner's group"); err != nil {
				t.Errorf("member %d = %v, want nil: it runs alone", i+1, err)
			}
		}
		for _, k := range []uint64{1, 2} {
			if !hasRow(t, f.db, f.users, k) {
				t.Errorf("row %d is not stored", k)
			}
		}
		if !exited.Load() {
			t.Error("the runner hook never ended a runner's goroutine")
		}
	})
	t.Run("a rollback panic whose fence notice ends the goroutine", func(t *testing.T) {
		t.Cleanup(bolttable.SetBatchBounds(2, time.Hour))
		f := newFixture(t)
		var rollbacks, notices atomic.Int32
		restore := sync.OnceFunc(bolttable.SetRollbackHook(func(rollback func() error) error {
			rollbacks.Add(1)
			_ = rollback()
			panic("engine rollback")
		}))
		t.Cleanup(restore)
		var once sync.Once
		t.Cleanup(bolttable.SetLatchHook(func(step int) {
			if step == 3 {
				notices.Add(1)
				once.Do(runtime.Goexit)
			}
		}))
		got := joinInOrder(t, f.db, nil,
			func(*bolttable.Tx) error { runtime.Goexit(); return nil },
			func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
		exiting := await(t, got[0], "the exiting member")
		other := await(t, got[1], "the other member")
		restore()
		if vs := panicValues(exiting); !slices.Equal(vs, []any{bolttable.Goexit{}, "engine rollback"}) {
			t.Errorf("the exiting member answered %v (panic values %v), want its Goexit joined with the rollback's panic", exiting, vs)
		}
		if !errors.Is(other, bolttable.ErrCommit) || errors.Is(other, bolttable.ErrWriteFenced) || !slices.Equal(panicValues(other), []any{"engine rollback"}) {
			t.Errorf("the other member = %v, want ErrCommit joined with the rollback's panic, never the fence", other)
		}
		if r, n := rollbacks.Load(), notices.Load(); r != 1 || n != 1 {
			t.Errorf("%d rollbacks and %d fence notices, want one of each", r, n)
		}
		wantAbandonedClose(t, f.db)
	})
}
