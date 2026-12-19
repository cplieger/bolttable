package bolttable_test

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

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
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "ready\n" {
		_ = stdin.Close()
		werr := cmd.Wait() // stderr is complete only once the child has been waited for
		t.Fatalf("child %s answered %q (%v), then %v: %s", action, line, err, werr, stderr.String())
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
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
