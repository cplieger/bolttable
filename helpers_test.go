package bolttable_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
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
	"time"

	"github.com/cplieger/bolttable/v2"
)

// watchdog is how long a test waits on work it started before it calls
// that work stuck (fake time in a synctest bubble). Past it, a wait that
// cannot end the work ends the binary by name (abortStray), since the work
// may still touch what the cleanups restore; one that can (a receive
// answering ok=false) ends the work and waits for it before it fails. A
// context or flock timeout drawn from it bounds the steps that observe it.
// Any other wait of a test falls to -timeout; a child action's, to its
// parent's deadline.
const watchdog = 2 * time.Minute

// receive answers what ch gives within the watchdog; ok is false when it
// passed first.
func receive[T any](ch <-chan T) (v T, ok bool) {
	select {
	case v = <-ch:
		return v, true
	case <-time.After(watchdog):
		return v, false
	}
}

func await[T any](t testing.TB, ch <-chan T, what string) T {
	t.Helper()
	v, ok := receive(ch)
	if !ok {
		abortStray(t, what+" never came")
	}
	return v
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
	for deadline := time.Now().Add(watchdog); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			abortStray(t, what+" never held")
		}
	}
}

func watchContext(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), watchdog)
	t.Cleanup(cancel)
	return ctx
}

// join answers what wait answers for db's worker, which wait must report
// gone within the watchdog.
func join(t testing.TB, what string, wait func(context.Context, *bolttable.DB) (bool, error), db *bolttable.DB) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), watchdog)
	defer cancel()
	joined, err := wait(ctx, db)
	if !joined {
		abortStray(t, fmt.Sprintf("%s never ended: %v", what, err))
	}
	return err
}

// restoreWorkerHook restores, at the test's end, a library hook a
// maintenance worker calls. Registered before the store's open, it runs
// after the open helper's closeAtEnd, whose joins have seen the store's
// workers leave.
func restoreWorkerHook(t testing.TB, restore func()) { t.Cleanup(restore) }

// restoreAfterClose closes the store *db then holds, then restores a hook
// its workers call. Called before the open, it runs after the open
// helper's closeAtEnd.
func restoreAfterClose(t testing.TB, db **bolttable.DB, restore func()) {
	t.Cleanup(func() {
		if *db != nil {
			closeChecked(t, *db)
		}
		restore()
	})
}

// liveOpens are the opens each Live admitted, a Reopen's included, until
// closeJoined takes them to join their workers.
var liveOpens = struct {
	m map[*bolttable.Live][]*bolttable.DB
	sync.Mutex
}{m: map[*bolttable.Live][]*bolttable.DB{}}

func recordLiveOpen(l *bolttable.Live, db *bolttable.DB) {
	liveOpens.Lock()
	defer liveOpens.Unlock()
	liveOpens.m[l] = append(liveOpens.m[l], db)
}

func opensOf(c interface{ Close(context.Context) error }) []*bolttable.DB {
	switch c := c.(type) {
	case *bolttable.DB:
		return []*bolttable.DB{c}
	case *bolttable.Live:
		liveOpens.Lock()
		defer liveOpens.Unlock()
		opens := liveOpens.m[c]
		delete(liveOpens.m, c)
		return opens
	}
	return nil
}

// closeJoined's deadline is its own, since a cleanup sees t.Context
// ended; the engine close and the joins' lock of the handle do not wait on
// it.
func closeJoined(t testing.TB, c interface{ Close(context.Context) error }) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), watchdog)
	defer cancel()
	return joinClosed(t, ctx, c, c.Close(ctx))
}

// joinClosed joins the maintenance workers of every writable open c
// served, which a Close does not wait for once their transactions ended.
// A refused Close (ErrMisuse, no ErrCloseFailed) joins nothing: the store
// may still serve.
func joinClosed(t testing.TB, ctx context.Context, c interface{ Close(context.Context) error }, err error) error {
	t.Helper()
	closed := errors.Is(err, bolttable.ErrCloseFailed)
	if _, held := errors.AsType[*bolttable.DrainError](err); held && !closed {
		abortStray(t, "the store's Close: "+err.Error())
	}
	if errors.Is(err, bolttable.ErrMisuse) && !closed {
		return err
	}
	for _, db := range opensOf(c) {
		for what, wait := range map[string]func(context.Context, *bolttable.DB) (bool, error){
			"the retired area's deletion": bolttable.WaitRetiredDeletion,
			"the change log's trim":       bolttable.WaitLogTrim,
		} {
			if joined, werr := wait(ctx, db); !joined {
				abortStray(t, fmt.Sprintf("%s outlived the store's Close: %v", what, werr))
			}
		}
	}
	return err
}

// closeChecked passes a fenced store's bare *WriteFenceError, which only
// repeats the write failure that fenced it.
func closeChecked(t testing.TB, c interface{ Close(context.Context) error }) {
	t.Helper()
	err := closeJoined(t, c)
	if _, fenced := err.(*bolttable.WriteFenceError); err != nil && !fenced {
		t.Errorf("the store's Close: %v", err)
	}
}

// closeAbandoned requires the close of a store whose engine a rollback
// abandoned to skip the engine's close. The Close is awaited, since an
// engine close there waits on the writer lock if the rollback left it held.
func closeAbandoned(t testing.TB, db *bolttable.DB) {
	t.Helper()
	fence, fenced := db.Err().(*bolttable.WriteFenceError)
	var engineClosed atomic.Bool
	restore := bolttable.SetEngineClose(func(err error) error { engineClosed.Store(true); return err })
	ctx := closeContext(t)
	closed := make(chan error, 1)
	go func() { closed <- db.Close(ctx) }()
	err := joinClosed(t, ctx, db, await(t, closed, "the abandoned store's Close"))
	restore()
	if !fenced || !errors.Is(err, fence) || !errors.Is(err, bolttable.ErrCloseFailed) || engineClosed.Load() {
		t.Errorf("Close = %v (the engine close called: %v), want the open's fence and the engine close skipped", err, engineClosed.Load())
	}
	if _, err := db.DiskFree(); !errors.Is(err, bolttable.ErrClosed) {
		t.Errorf("DiskFree after the Close = %v, want ErrClosed", err)
	}
	go func() { closed <- db.Close(ctx) }()
	if err := await(t, closed, "the abandoned store's second Close"); err != nil {
		t.Errorf("a second Close = %v, want nil: the first did not close", err)
	}
}

func closeFenced(t testing.TB, c interface{ Close(context.Context) error }, fence error) {
	t.Helper()
	err := closeJoined(t, c)
	if _, fenced := fence.(*bolttable.WriteFenceError); !fenced || err != fence || errors.Is(err, bolttable.ErrCloseFailed) {
		t.Errorf("Close = %v, want the open's fence %v alone", err, fence)
	}
}

// abortStray reports why under the test's name and ends the binary at
// once: a panic would still run the cleanups that restore what a stray
// worker or child may touch. Without -v the test's earlier output is lost,
// so why carries what the test would have reported.
func abortStray(t testing.TB, why string) {
	t.Helper()
	fmt.Printf("--- FAIL: %s (stray)\n    %s\n", t.Name(), why)
	os.Exit(1)
}

func closeAtEnd(t testing.TB, c interface{ Close(context.Context) error }) {
	t.Cleanup(func() { closeChecked(t, c) })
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
	bolttable.SetLiveOpenHook(recordLiveOpen)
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
	// One goroutine reads the ready line, then owns the child's Wait,
	// which os/exec allows only once the reads are done.
	lines := make(chan string, 1)
	exited := make(chan error, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		lines <- line
		exited <- cmd.Wait()
	}()
	if line, ok := receive(lines); !ok || line != "ready\n" {
		_ = cmd.Process.Kill()
		if werr, ok := receive(exited); ok { // stderr is complete only once Wait returned
			t.Fatalf("child %s answered %q, then %v: %s", action, line, werr, stderr.String())
		}
		abortStray(t, fmt.Sprintf("child %s answered %q and outlived its kill", action, line))
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		werr, ok := receive(exited)
		switch {
		case !ok:
			_ = cmd.Process.Kill()
			if _, ok := receive(exited); !ok {
				abortStray(t, "child "+action+" still ran at the watchdog after its stdin closed, and outlived its kill")
			}
			t.Errorf("child %s still ran at the watchdog after its stdin closed", action)
		case werr != nil:
			t.Errorf("child %s: %v: %s", action, werr, stderr.String())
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
