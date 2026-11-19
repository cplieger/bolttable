package settingstore

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// saveResult is what one save answered, and when.
type saveResult struct {
	at  time.Time
	err error
	a   readAnswer
}

// libraryReq saves the library section at its current tag with ceiling.
func libraryReq(s *Store[testDoc], ceiling int) *saveRequest {
	return &saveRequest{
		Section: "library", Value: []byte(libraryBody(8080, ceiling)),
		IfMatch: sectionTag(s, "library"), Credential: "key:test",
	}
}

// saveAsync runs the save req on its own goroutine.
func saveAsync(ctx context.Context, s *Store[testDoc], req *saveRequest) <-chan saveResult {
	ch := make(chan saveResult, 1)
	go func() {
		a, err := s.save(ctx, req)
		ch <- saveResult{a: a, err: err, at: time.Now()}
	}()
	return ch
}

// answered waits up to within for the save on ch to answer.
func answered(t *testing.T, ch <-chan saveResult, within time.Duration, what string) saveResult {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("%s: save = %v", what, r.err)
		}
		return r
	case <-time.After(within):
		t.Fatalf("%s: the save did not answer within %v", what, within)
		return saveResult{}
	}
}

// stillWaiting fails the test when the save on ch answers within a short
// window.
func stillWaiting(t *testing.T, ch <-chan saveResult, why string) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("the save answered %s (pending %v, err %v), want it still waiting", why, r.a.DerivePending, r.err)
	case <-time.After(100 * time.Millisecond):
	}
}

// committedRevision waits until the document is at revision rev.
func committedRevision(t *testing.T, s *Store[testDoc], rev uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for s.Current().Revision != rev {
		if time.Now().After(deadline) {
			t.Fatalf("document revision %d, want %d", s.Current().Revision, rev)
		}
		time.Sleep(time.Millisecond)
	}
}

// gates holds each run of runs until its release, closing its entered
// channel when it arrives; every other run passes.
func gates(runs ...int) (before func(context.Context, int) error, entered map[int]chan struct{}, release map[int]func()) {
	entered, release = map[int]chan struct{}{}, map[int]func(){}
	out := map[int]chan struct{}{}
	for _, n := range runs {
		in, o := make(chan struct{}), make(chan struct{})
		entered[n], out[n] = in, o
		release[n] = sync.OnceFunc(func() { close(o) })
	}
	return func(_ context.Context, i int) error {
		if in, ok := entered[i]; ok {
			close(in)
			<-out[i]
		}
		return nil
	}, entered, release
}

// startedDerived is a derived store whose start's run has committed.
func startedDerived(t *testing.T) (*engineConfig[testDoc], *product, *Store[testDoc]) {
	t.Helper()
	c, p, _ := deriveConfig(t)
	c.logger = slog.New(slog.DiscardHandler)
	s := openDerived(t, c, p)
	p.awaitRun(t)
	settle(t, s)
	return c, p, s
}

func TestSaveAnswersAfterDerive(t *testing.T) {
	_, p, s := startedDerived(t)
	before, entered, release := gate(1)
	t.Cleanup(release)
	p.setBefore(before)
	ch := saveAsync(t.Context(), s, libraryReq(s, 6))
	await(t, entered, "the save's run")
	stillWaiting(t, ch, "while its run is in flight")
	release()
	got := answered(t, ch, 5*time.Second, "after its run committed")
	if got.a.DerivePending {
		t.Error("derive_pending = true after the save's run committed, want false")
	}
	if got.a.Revision != 2 {
		t.Errorf("revision = %d, want the committed 2", got.a.Revision)
	}
	if rows := p.rowsOf(t); rows["ceiling"] != "6" {
		t.Errorf("product ceiling = %q when the save answered, want its run's 6", rows["ceiling"])
	}
}

func TestSaveWithoutDeriveAnswersAtOnce(t *testing.T) {
	c, _ := testConfig(t)
	s := openStore(t, c)
	got := answered(t, saveAsync(t.Context(), s, libraryReq(s, 6)), time.Second, "a store with no derived state")
	if got.a.DerivePending || got.a.Revision != 2 {
		t.Errorf("answer = revision %d, derive_pending %v; want 2, false", got.a.Revision, got.a.DerivePending)
	}
}

func TestSaveDeriveErrorAnswersPending(t *testing.T) {
	t.Run("run_fails", func(t *testing.T) {
		_, p, s := startedDerived(t)
		p.setBefore(func(_ context.Context, n int) error {
			if n == 1 {
				return errBoom
			}
			return nil
		})
		got := answered(t, saveAsync(t.Context(), s, libraryReq(s, 6)), 5*time.Second, "a failed run")
		if !got.a.DerivePending || got.a.Revision != 2 {
			t.Errorf("answer = revision %d, derive_pending %v; want 2, true", got.a.Revision, got.a.DerivePending)
		}
		if !errors.Is(s.Derived(), errBoom) || p.callCount() != 2 {
			t.Fatalf("Derived %v after %d runs when the save answered, want its run's failure", s.Derived(), p.callCount())
		}
		if rows := p.rowsOf(t); rows["ceiling"] != "4" {
			t.Errorf("product ceiling = %q after the failed run, want the start's 4", rows["ceiling"])
		}
		next := answered(t, saveAsync(t.Context(), s, libraryReq(s, 7)), 5*time.Second, "the next save")
		if next.a.DerivePending || s.Derived() != nil {
			t.Errorf("next save derive_pending %v, Derived %v; want the catch-up committed", next.a.DerivePending, s.Derived())
		}
		if rows := p.rowsOf(t); rows["ceiling"] != "7" {
			t.Errorf("product ceiling = %q after the next save, want 7", rows["ceiling"])
		}
	})
	t.Run("bound_passes", func(t *testing.T) {
		c, p, s := startedDerived(t)
		c.derive.wait = 200 * time.Millisecond
		before, entered, release := gate(1)
		t.Cleanup(release)
		p.setBefore(before)
		start := time.Now()
		got := answered(t, saveAsync(t.Context(), s, libraryReq(s, 6)), 5*time.Second, "past the bound")
		if !got.a.DerivePending || got.a.Revision != 2 {
			t.Errorf("answer = revision %d, derive_pending %v; want 2, true", got.a.Revision, got.a.DerivePending)
		}
		if waited := got.at.Sub(start); waited < 200*time.Millisecond {
			t.Errorf("answered after %v, want the 200ms bound waited out", waited)
		}
		await(t, entered, "the save's run")
		release()
		settle(t, s)
		if rows := p.rowsOf(t); rows["ceiling"] != "6" {
			t.Errorf("product ceiling = %q once the run caught up, want 6", rows["ceiling"])
		}
	})
}

func TestSaveNotAnsweredByEarlierRun(t *testing.T) {
	_, p, s := startedDerived(t)
	before, entered, release := gates(1, 2)
	t.Cleanup(func() {
		release[1]()
		release[2]()
	})
	p.setBefore(before)
	if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	await(t, entered[1], "the swap's run")
	ch := saveAsync(t.Context(), s, libraryReq(s, 6))
	committedRevision(t, s, 2)
	release[1]()
	if earlier := p.awaitRun(t); earlier.doc.Library.Ceiling != 4 {
		t.Fatalf("the run in flight at the save read ceiling %d, want 4", earlier.doc.Library.Ceiling)
	}
	stillWaiting(t, ch, "after a run that started before its commit")
	await(t, entered[2], "the save's run")
	release[2]()
	got := answered(t, ch, 5*time.Second, "after its own run")
	if got.a.DerivePending {
		t.Error("derive_pending = true after the save's run committed, want false")
	}
	if own := p.awaitRun(t); own.doc.Library.Ceiling != 6 {
		t.Errorf("the save's run read ceiling %d, want 6", own.doc.Library.Ceiling)
	}
}

func TestSaveWaitsThroughRequeuedRun(t *testing.T) {
	_, p, s := startedDerived(t)
	gated, entered, release := gates(1, 2)
	t.Cleanup(func() {
		release[1]()
		release[2]()
	})
	p.setBefore(func(ctx context.Context, n int) error {
		err := gated(ctx, n)
		if n == 1 {
			return bolttable.ErrClosed
		}
		return err
	})
	ch := saveAsync(t.Context(), s, libraryReq(s, 6))
	await(t, entered[1], "the save's run")
	if err := p.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	release[1]()
	if first := p.awaitRun(t); !errors.Is(first.err, bolttable.ErrClosed) {
		t.Fatalf("the run across the product swap = %v, want ErrClosed", first.err)
	}
	stillWaiting(t, ch, "after its run met the product file's swap")
	await(t, entered[2], "the run after the swap")
	release[2]()
	if got := answered(t, ch, 5*time.Second, "after the run that committed"); got.a.DerivePending {
		t.Error("derive_pending = true after the rerun committed, want false")
	}
}

func TestSaveWaitCancelledAnswersPending(t *testing.T) {
	_, p, s := startedDerived(t)
	before, entered, release := gate(1)
	t.Cleanup(release)
	p.setBefore(before)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ch := saveAsync(ctx, s, libraryReq(s, 6))
	await(t, entered, "the save's run")
	stillWaiting(t, ch, "before its context ended")
	cancel()
	got := answered(t, ch, time.Second, "its context ended")
	if !got.a.DerivePending || got.a.Revision != 2 {
		t.Errorf("answer = revision %d, derive_pending %v; want 2, true", got.a.Revision, got.a.DerivePending)
	}
	release()
	if run := p.awaitRun(t); run.err != nil || run.doc.Library.Ceiling != 6 {
		t.Errorf("the save's run = ceiling %d, %v; want 6 committed", run.doc.Library.Ceiling, run.err)
	}
	settle(t, s)
	p.noRun(t, "after the cancelled save's run committed")
}

func TestSaveWaitBoundedByDeadline(t *testing.T) {
	t.Run("deadline_before_the_wait", func(t *testing.T) {
		_, p, s := startedDerived(t)
		before, _, release := gate(1)
		t.Cleanup(release)
		p.setBefore(before)
		req := libraryReq(s, 6)
		req.Deadline = time.Now().Add(2 * time.Second)
		got := answered(t, saveAsync(t.Context(), s, req), 5*time.Second, "a deadline 2 s ahead")
		if !got.a.DerivePending {
			t.Error("derive_pending = false with the run still blocked, want true")
		}
		if margin := req.Deadline.Sub(got.at); margin > time.Second || margin <= 0 {
			t.Errorf("answered %v before the deadline, want within the last second before it", margin)
		}
	})
	t.Run("deadline_inside_the_margin", func(t *testing.T) {
		_, p, s := startedDerived(t)
		before, _, release := gate(1)
		t.Cleanup(release)
		p.setBefore(before)
		req := libraryReq(s, 6)
		req.Deadline = time.Now().Add(500 * time.Millisecond)
		got := answered(t, saveAsync(t.Context(), s, req), 5*time.Second, "a deadline 500ms ahead")
		if !got.a.DerivePending || !got.at.Before(req.Deadline) {
			t.Errorf("derive_pending %v, answered %v before the deadline; want true, before it", got.a.DerivePending, req.Deadline.Sub(got.at))
		}
	})
	t.Run("wait_before_the_deadline", func(t *testing.T) {
		c, p, s := startedDerived(t)
		c.derive.wait = 300 * time.Millisecond
		before, _, release := gate(1)
		t.Cleanup(release)
		p.setBefore(before)
		req := libraryReq(s, 6)
		start := time.Now()
		req.Deadline = start.Add(5 * time.Second)
		got := answered(t, saveAsync(t.Context(), s, req), 5*time.Second, "a 300ms wait")
		if waited := got.at.Sub(start); !got.a.DerivePending || waited < 300*time.Millisecond || waited > 3*time.Second {
			t.Errorf("derive_pending %v after %v, want true after the 300ms wait", got.a.DerivePending, waited)
		}
	})
}

func TestSaveWaitBound(t *testing.T) {
	commit := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		deadline time.Time
		want     time.Time
		name     string
		wait     time.Duration
	}{
		{name: "default_wait", want: commit.Add(10 * time.Second)},
		{name: "set_wait", wait: 3 * time.Second, want: commit.Add(3 * time.Second)},
		{name: "deadline_first", deadline: commit.Add(5 * time.Second), want: commit.Add(4 * time.Second)},
		{name: "wait_first", wait: 3 * time.Second, deadline: commit.Add(10 * time.Second), want: commit.Add(3 * time.Second)},
		{name: "deadline_inside_the_margin", deadline: commit.Add(500 * time.Millisecond), want: commit.Add(-500 * time.Millisecond)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := waitBound(commit, tc.wait, tc.deadline); !got.Equal(tc.want) {
				t.Errorf("waitBound(wait %v, deadline %v) = commit%+v, want commit%+v", tc.wait, offset(commit, tc.deadline), got.Sub(commit), tc.want.Sub(commit))
			}
		})
	}
}

// offset names when, a deadline, relative to commit.
func offset(commit, when time.Time) string {
	if when.IsZero() {
		return "none"
	}
	return "commit" + when.Sub(commit).String()
}

func TestImportDoesNotWaitOnDerivingSave(t *testing.T) {
	for _, q := range []quiet{quietWrites, quietAll} {
		t.Run(map[quiet]string{quietWrites: "quiet_writes", quietAll: "quiet_all"}[q], func(t *testing.T) {
			_, p, s := startedDerived(t)
			// cancelGate: quietAll cancels the run in flight and waits for it.
			before, entered := cancelGate(1)
			p.setBefore(before)
			ch := saveAsync(t.Context(), s, libraryReq(s, 6))
			await(t, entered, "the save's run")
			stillWaiting(t, ch, "before the quiesce")
			start := time.Now()
			resume := mustQuiesce(t, s, q)
			if took := time.Since(start); took > time.Second {
				t.Errorf("quiesce took %v with a save waiting, want under 1s", took)
			}
			got := answered(t, ch, time.Second, "released by the quiesce")
			if !got.a.DerivePending || got.a.Revision != 2 {
				t.Errorf("released save = revision %d, derive_pending %v; want 2, true", got.a.Revision, got.a.DerivePending)
			}
			held := answered(t, saveAsync(t.Context(), s, libraryReq(s, 7)), time.Second, "a save while quiesced")
			if !held.a.DerivePending || held.a.Revision != 3 {
				t.Errorf("save while quiesced = revision %d, derive_pending %v; want 3, true", held.a.Revision, held.a.DerivePending)
			}
			resume()
			if q == quietWrites {
				// The run quietWrites left running ends at the store's Close.
				return
			}
			if run := p.awaitRun(t); !errors.Is(run.err, context.Canceled) {
				t.Errorf("run in flight at quietAll = %v, want cancelled", run.err)
			}
			settle(t, s)
			after := answered(t, saveAsync(t.Context(), s, libraryReq(s, 8)), 5*time.Second, "a save after resume")
			if after.a.DerivePending {
				t.Error("save after resume derive_pending = true, want it to wait for its run again")
			}
		})
	}
}

func TestCloseReleasesWaitingSave(t *testing.T) {
	_, p, s := startedDerived(t)
	before, entered := cancelGate(1)
	p.setBefore(before)
	ch := saveAsync(t.Context(), s, libraryReq(s, 6))
	await(t, entered, "the save's run")
	stillWaiting(t, ch, "before Close")
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := answered(t, ch, time.Second, "released by Close"); !got.a.DerivePending {
		t.Error("derive_pending = false for a save Close released, want true")
	}
	if got := answered(t, saveAsync(t.Context(), s, libraryReq(s, 7)), time.Second, "a save after Close"); !got.a.DerivePending {
		t.Error("derive_pending = false for a save after Close, want true")
	}
}
