package bolttabletest_test

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// recorder is a testing.TB that records failures instead of failing the
// test; Fatal and FailNow end the helper's goroutine.
type recorder struct {
	testing.TB
	mu     sync.Mutex
	failed bool
	text   []string
}

func (r *recorder) note(failed bool, s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failed = r.failed || failed
	r.text = append(r.text, s)
}

func (*recorder) Helper()                     {}
func (r *recorder) Log(a ...any)              { r.note(false, fmt.Sprint(a...)) }
func (r *recorder) Logf(f string, a ...any)   { r.note(false, fmt.Sprintf(f, a...)) }
func (r *recorder) Error(a ...any)            { r.note(true, fmt.Sprint(a...)) }
func (r *recorder) Errorf(f string, a ...any) { r.note(true, fmt.Sprintf(f, a...)) }
func (r *recorder) Fail()                     { r.note(true, "") }
func (r *recorder) FailNow()                  { r.Fail(); runtime.Goexit() }
func (r *recorder) Fatal(a ...any)            { r.Error(a...); runtime.Goexit() }
func (r *recorder) Fatalf(f string, a ...any) { r.Errorf(f, a...); runtime.Goexit() }
func (r *recorder) Failed() bool              { r.mu.Lock(); defer r.mu.Unlock(); return r.failed }
func (r *recorder) output() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.text, "\n")
}

// record runs fn against a recorder on its own goroutine.
func record(t *testing.T, fn func(tb testing.TB)) *recorder {
	t.Helper()
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(r)
	}()
	<-done
	return r
}

// wantPass and wantFail check a recorded run, and wantFail that its output
// holds each of parts.
func wantPass(t *testing.T, what string, r *recorder) {
	t.Helper()
	if r.Failed() {
		t.Errorf("%s failed:\n%s", what, r.output())
	}
}

func wantFail(t *testing.T, what string, r *recorder, parts ...string) {
	t.Helper()
	if !r.Failed() {
		t.Errorf("%s passed, want a failure", what)
		return
	}
	for _, p := range parts {
		if !strings.Contains(r.output(), p) {
			t.Errorf("%s: the failure does not hold %q:\n%s", what, p, r.output())
		}
	}
}
