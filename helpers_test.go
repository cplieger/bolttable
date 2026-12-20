package bolttable_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// watchdog bounds each wait a test puts it on, which a correct run ends
// long before. It turns a hang into a failure naming what never came, and
// is never a verdict.
const watchdog = 2 * time.Minute

// reportMargin is what every wait leaves of the test binary's -timeout,
// so waits that add up past it fail by name before the timeout ends the
// run and its unprinted failures.
const reportMargin = 20 * time.Second

// binaryDeadline is the test binary's -timeout deadline, read in TestMain;
// zero when it has none.
var binaryDeadline time.Time

// waitLimit is how long one wait may last: the watchdog, cut so it ends
// reportMargin before the test binary's deadline.
func waitLimit() time.Duration {
	if binaryDeadline.IsZero() {
		return watchdog
	}
	return max(min(watchdog, time.Until(binaryDeadline)-reportMargin), 0)
}

// receive answers what ch gives within the wait limit; ok is false when
// the limit passed first.
func receive[T any](ch <-chan T) (v T, ok bool) {
	select {
	case v = <-ch:
		return v, true
	case <-time.After(waitLimit()):
		return v, false
	}
}

func await[T any](t testing.TB, ch <-chan T, what string) T {
	t.Helper()
	v, ok := receive(ch)
	if !ok {
		t.Fatalf("%s never came", what)
	}
	return v
}

// returns runs call on a goroutine of its own and answers what it
// returned, failing the test when the wait limit passes first: a
// regression that strands a lock blocks that goroutine, not the test. A
// panic in call goes on in the caller; a call that ends its goroutine, as
// a t.Fatal inside it does, ends the test.
func returns[T any](t testing.TB, what string, call func() T) T {
	t.Helper()
	type ending struct {
		v        T
		panicked any
		returned bool
	}
	ended := make(chan ending, 1)
	go func() {
		var e ending
		defer func() {
			if !e.returned {
				e.panicked = recover()
			}
			ended <- e
		}()
		e.v = call()
		e.returned = true
	}()
	e, ok := receive(ended)
	switch {
	case !ok:
		t.Fatalf("%s never returned", what)
	case e.panicked != nil:
		panic(e.panicked)
	case !e.returned:
		if !t.Failed() {
			t.Errorf("%s ended its goroutine", what)
		}
		t.FailNow()
	}
	return e.v
}

// result is a call's two answers, for returns.
type result[T any] struct {
	v   T
	err error
}

// returns2 is returns for a call that answers a value and an error.
func returns2[T any](t testing.TB, what string, call func() (T, error)) (T, error) {
	t.Helper()
	r := returns(t, what, func() result[T] {
		v, err := call()
		return result[T]{v, err}
	})
	return r.v, r.err
}

// bubble runs f in a synctest bubble, bounded in real time: a goroutine
// the bubble cannot count as durably blocked, one waiting on a mutex,
// stops its fake clock and so every wait inside it. Past the wait limit
// the test binary ends with every goroutine's stack and the test's name.
func bubble(t *testing.T, f func(t *testing.T)) {
	t.Helper()
	stop := time.AfterFunc(waitLimit(), func() {
		buf := make([]byte, 1<<20)
		_, _ = os.Stderr.Write(buf[:runtime.Stack(buf, true)])
		panic(t.Name() + ": the synctest bubble outlived the watchdog")
	})
	defer stop.Stop()
	synctest.Test(t, f)
}

// exitsUnanswered runs f on a goroutine of its own and fails the test
// unless that goroutine ends without f returning: a test hook ended it.
func exitsUnanswered(t testing.TB, what string, f func()) {
	t.Helper()
	exited := make(chan struct{})
	var returned atomic.Bool
	go func() {
		defer close(exited)
		f()
		returned.Store(true)
	}()
	await(t, exited, what+"'s goroutine")
	if returned.Load() {
		t.Errorf("%s returned, want its goroutine ended", what)
	}
}

// eventually polls cond, which must return at once. In a synctest bubble,
// synctest.Wait and one check replace it.
func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(waitLimit()); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s never held", what)
		}
	}
}

func watchContext(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), waitLimit())
	t.Cleanup(cancel)
	return ctx
}

// join answers what wait answers for db's worker, failing the test when
// the wait limit ended the wait, since that worker may still run.
func join(t testing.TB, what string, wait func(context.Context, *bolttable.DB) (bool, error), db *bolttable.DB) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), waitLimit())
	defer cancel()
	j := returns(t, what+"'s join", func() result[bool] {
		joined, err := wait(ctx, db)
		return result[bool]{joined, err}
	})
	if !j.v {
		t.Fatalf("%s never ended", what)
	}
	return j.err
}

// workerOutlived is set once a maintenance worker of this test binary
// outlived its store's Close: from then on no hook a worker calls is
// restored, since restoring it would race that worker.
var workerOutlived atomic.Bool

// restoreWorkerHook restores, at the test's end, a library hook a
// maintenance worker calls, unless a worker outlived a Close
// (workerOutlived). Registered before the store's open, it runs after the
// open helper's closeAtEnd.
func restoreWorkerHook(t testing.TB, restore func()) {
	t.Cleanup(func() {
		if !workerOutlived.Load() {
			restore()
		}
	})
}

// restoreAfterClose is restoreWorkerHook once a Close of the store *db then
// holds has stopped every worker that may call the hook. Called before the
// open, it closes *db after the open helper's closeAtEnd.
func restoreAfterClose(t testing.TB, db **bolttable.DB, restore func()) {
	t.Cleanup(func() {
		if *db != nil {
			closeJoined(t, *db)
		}
		if !workerOutlived.Load() {
			restore()
		}
	})
}

// closeJoined closes c and waits for its workers to leave, which a Close
// does not wait for once their transactions ended. It runs in a cleanup,
// where t.Context() has ended, so it bounds itself, the Close included,
// and fails the test when a worker or the Close outlived it.
func closeJoined(t testing.TB, c interface{ Close(context.Context) error }) {
	t.Helper()
	closed := make(chan error, 1)
	go func() { closed <- c.Close(closeContext(t)) }()
	err, ok := receive(closed)
	if !ok {
		workerOutlived.Store(true)
		t.Error("the store's Close never returned")
		return
	}
	if _, outlived := errors.AsType[*bolttable.DrainError](err); outlived {
		workerOutlived.Store(true)
		t.Error("a worker outlived the store's Close")
		return
	}
	db, ok := c.(*bolttable.DB)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit())
	defer cancel()
	for what, wait := range map[string]func(context.Context, *bolttable.DB) (bool, error){
		"the retired area's deletion": bolttable.WaitRetiredDeletion,
		"the change log's trim":       bolttable.WaitLogTrim,
	} {
		ch := make(chan bool, 1)
		go func() {
			joined, _ := wait(ctx, db)
			ch <- joined
		}()
		if joined, ok := receive(ch); !ok || !joined {
			workerOutlived.Store(true)
			t.Errorf("%s outlived the store's Close", what)
		}
	}
}

func closeAtEnd(t testing.TB, c interface{ Close(context.Context) error }) {
	t.Cleanup(func() { closeJoined(t, c) })
}

// expiring is a context whose deadline passes when expire is called, so a
// call is seen waiting before the deadline its test judges.
type expiring struct {
	deadline time.Time
	done     chan struct{}
	once     sync.Once
}

func (c *expiring) Deadline() (time.Time, bool) { return c.deadline, true }
func (c *expiring) Done() <-chan struct{}       { return c.done }
func (*expiring) Value(any) any                 { return nil }
func (c *expiring) expire()                     { c.once.Do(func() { close(c.done) }) }

func (c *expiring) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// expired answers what call answers when its context's deadline passes
// once call's goroutine is parked in a select, and fails the test when
// call answers before. The select it sees is the first one call's
// goroutine parks in, so that must be the wait under test, and no other
// expired call may be in flight.
func expired(t testing.TB, call func(context.Context) error) error {
	t.Helper()
	ctx := &expiring{deadline: time.Now().Add(watchdog), done: make(chan struct{})}
	t.Cleanup(ctx.expire)
	answer := make(chan error, 1)
	go func() { answer <- call(ctx) }()
	var early error
	answered := false
	eventually(t, "the call waiting", func() bool {
		select {
		case early = <-answer:
			answered = true
			return true
		default:
			return parked("select", "", "bolttable/v2_test.expired.func")
		}
	})
	if answered {
		t.Fatalf("the call answered %v before its deadline passed", early)
	}
	ctx.expire()
	return await(t, answer, "the call's answer after its deadline")
}

func blockedIn(t testing.TB, wait, top, caller string) {
	t.Helper()
	eventually(t, "a goroutine in "+caller+" parked in "+top, func() bool { return parked(wait, top, caller) })
}

// parked reports whether a goroutine whose stack holds caller is parked
// in wait (its header's reason, such as "select"; empty for any) with top,
// when set, as its first frame: one that only passes through top may not
// have parked yet.
func parked(wait, top, caller string) bool {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	for n == len(buf) {
		buf = make([]byte, 2*len(buf))
		n = runtime.Stack(buf, true)
	}
	for g := range strings.SplitSeq(string(buf[:n]), "\n\n") {
		header, frames, _ := strings.Cut(g, "\n")
		if strings.Contains(header, "["+wait) && (top == "" || strings.HasPrefix(frames, "github.com/cplieger/"+top)) && strings.Contains(frames, caller) {
			return true
		}
	}
	return false
}

// recorder is a slog handler that keeps every record it handles.
type recorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (*recorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *recorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec.Clone())
	return nil
}

func (r *recorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *recorder) WithGroup(string) slog.Handler      { return r }

// all answers a copy of the records handled so far.
func (r *recorder) all() []slog.Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]slog.Record(nil), r.records...)
}

// attrs answers a record's attributes by key.
func attrs(rec slog.Record) map[string]slog.Value {
	m := map[string]slog.Value{}
	rec.Attrs(func(a slog.Attr) bool {
		m[a.Key] = a.Value
		return true
	})
	return m
}

func newRecorder() (*recorder, *slog.Logger) {
	r := &recorder{}
	return r, slog.New(r)
}

// setDefaultLogger makes l the process's default logger until the test
// ends and answers the one it replaced. The default is process-wide, so
// no test that sets or reads it may run with t.Parallel.
func setDefaultLogger(t *testing.T, l *slog.Logger) (prev *slog.Logger) {
	t.Helper()
	prev = slog.Default()
	slog.SetDefault(l)
	t.Cleanup(func() { slog.SetDefault(prev) })
	return prev
}

// childEnv names the action a re-executed test binary runs instead of its
// tests (see TestMain).
const childEnv = "BOLTTABLE_TEST_CHILD"

// TestMain lets a test re-execute its own binary as a child process: with
// childEnv set, the binary runs that action and exits.
func TestMain(m *testing.M) {
	if action := os.Getenv(childEnv); action != "" {
		os.Exit(runChild(action, os.Getenv(childEnv+"_PATH")))
	}
	flag.Parse()
	if d, err := time.ParseDuration(flag.Lookup("test.timeout").Value.String()); err == nil && d > 0 {
		binaryDeadline = time.Now().Add(d)
	}
	os.Exit(m.Run())
}

// childActions are what a child process can do, by name. Each writes
// "ready" to stdout once its effect holds, then holds it until stdin closes.
var childActions = map[string]func(path string) error{}

func runChild(action, path string) int {
	f, ok := childActions[action]
	if !ok {
		_, _ = os.Stderr.WriteString("unknown child action " + action + "\n")
		return 2
	}
	if err := f(path); err != nil {
		_, _ = os.Stderr.WriteString(err.Error() + "\n")
		return 1
	}
	return 0
}

// holdUntilStdinCloses reports ready and waits for the parent to close stdin.
func holdUntilStdinCloses() {
	_, _ = os.Stdout.WriteString("ready\n")
	_, _ = io.Copy(io.Discard, os.Stdin)
}

// startChild runs action on path in a child process and returns once the
// child reports ready; the child ends when the test does.
func startChild(t *testing.T, action, path string) {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), childEnv+"="+action, childEnv+"_PATH="+path)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// A child that never reports ready is killed at the watchdog, which
	// ends the read; a ready line read as it fires is not taken.
	kill := time.AfterFunc(waitLimit(), func() { _ = cmd.Process.Kill() })
	line, err := bufio.NewReader(stdout).ReadString('\n')
	late := !kill.Stop()
	if late || err != nil || line != "ready\n" {
		_ = cmd.Process.Kill()
		werr := cmd.Wait() // stderr is complete only once the child has been waited for
		t.Fatalf("child %s answered %q (%v, at the watchdog %v), then %v: %s", action, line, err, late, werr, stderr.String())
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		kill := time.AfterFunc(waitLimit(), func() { _ = cmd.Process.Kill() })
		err := cmd.Wait()
		switch {
		case !kill.Stop():
			t.Errorf("child %s still ran at the watchdog after its stdin closed: %s", action, stderr.String())
		case err != nil:
			t.Errorf("child %s: %v: %s", action, err, stderr.String())
		}
	})
}

// snapshot reads every regular file under dir with its mode, and every
// other entry's mode, keyed by path relative to dir.
func snapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	m := map[string]string{}
	err := filepath.Walk(dir, func(path string, fi os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, path)
		m[rel] = fi.Mode().String()
		if fi.Mode().IsRegular() {
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			m[rel] += " " + string(b)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// sameTree fails the test when dir no longer matches the snapshot before.
func sameTree(t *testing.T, dir string, before map[string]string) {
	t.Helper()
	after := snapshot(t, dir)
	for k, v := range before {
		if after[k] != v {
			t.Errorf("%s changed: %q, was %q", k, after[k], v)
		}
	}
	for k := range after {
		if _, ok := before[k]; !ok {
			t.Errorf("%s appeared", k)
		}
	}
}
