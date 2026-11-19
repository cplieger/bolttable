package changefeed

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cplieger/bolttable"
)

// catchUp asks view for source's changes since rev in the view's current
// epoch, failing the test on an error.
func (fx *fixture) catchUp(t testing.TB, view int, source string, since uint64, kinds ...string) catchUpAnswer {
	t.Helper()
	epoch := fx.feed.stateOf(t, view, source).epoch
	a, err := fx.feed.catchUp(t.Context(), view, &catchUpRequest{source: source, epoch: epoch, since: since, kinds: kinds})
	if err != nil {
		t.Fatalf("catch-up of %s since %d: %v", source, since, err)
	}
	return a
}

// rowNames lists the names of a's upserted rows of kind.
func rowNames(a *catchUpAnswer, kind string) []string {
	var names []string
	for _, r := range a.upserts[kind] {
		names = append(names, r.(row).Name)
	}
	return names
}

// wantFull checks a is a full answer at epoch and rev holding nothing else.
func wantFull(t *testing.T, a *catchUpAnswer, epoch string, rev uint64) {
	t.Helper()
	if !a.full || a.epoch != epoch || a.rev != rev || len(a.upserts) != 0 || len(a.removed) != 0 || len(a.signals) != 0 {
		t.Errorf("answer = %+v, want full at epoch %s rev %d with nothing else", *a, epoch, rev)
	}
}

func wantPartial(t *testing.T, a *catchUpAnswer, rev uint64) {
	t.Helper()
	if a.full || a.rev != rev {
		t.Errorf("answer full %v rev %d, want a partial answer at rev %d", a.full, a.rev, rev)
	}
}

func del(tx *bolttable.Tx, tb *bolttable.Table[[]byte, row], keys ...string) error {
	for _, k := range keys {
		if _, err := tb.Delete(tx, []byte(k)); err != nil {
			return err
		}
	}
	return nil
}

func TestCatchUpDeleteIsRemoval(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1", "r2", "r3") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return del(tx, fx.runs, "r1") })

	a := fx.catchUp(t, viewAdmin, "store", 0, "runs")
	wantPartial(t, &a, 2)
	if got := rowNames(&a, "runs"); !slices.Equal(got, []string{"r2", "r3"}) {
		t.Errorf("upserts since 0 = %v, want [r2 r3]", got)
	}
	if got := a.removed["runs"]; !slices.Equal(got, []string{"r1"}) {
		t.Errorf("removed since 0 = %v, want [r1]", got)
	}
	a = fx.catchUp(t, viewAdmin, "store", 1, "runs")
	if len(a.upserts) != 0 || !slices.Equal(a.removed["runs"], []string{"r1"}) {
		t.Errorf("since 1: upserts %v removed %v, want none and [r1]", a.upserts, a.removed)
	}
}

func TestCatchUpFullPastTrim(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 3})
	for i := 1; i <= 6; i++ {
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, fmt.Sprintf("r%d", i)) })
	}
	epoch := fx.feed.stateOf(t, viewAdmin, "store").epoch
	for _, since := range []uint64{0, 2} {
		a := fx.catchUp(t, viewAdmin, "store", since)
		wantFull(t, &a, epoch, 6)
	}
	a := fx.catchUp(t, viewAdmin, "store", 3)
	wantPartial(t, &a, 6)
	if got := rowNames(&a, "runs"); !slices.Equal(got, []string{"r4", "r5", "r6"}) {
		t.Errorf("upserts since 3 = %v, want [r4 r5 r6]", got)
	}
}

func TestCatchUpFullAboveHead(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })
	epoch := fx.feed.stateOf(t, viewAdmin, "store").epoch
	for _, since := range []uint64{3, 1 << 40} {
		a := fx.catchUp(t, viewAdmin, "store", since)
		wantFull(t, &a, epoch, 2)
	}
	a := fx.catchUp(t, viewAdmin, "store", 2)
	wantPartial(t, &a, 2)
	if len(a.upserts) != 0 || len(a.removed) != 0 || len(a.signals) != 0 {
		t.Errorf("since the head: %+v, want nothing", a)
	}
}

func TestCatchUpFullPastMaxSubjects(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100, maxSubjects: 3})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1", "r2", "r3") })
	a := fx.catchUp(t, viewAdmin, "store", 0)
	wantPartial(t, &a, 1)
	if got := rowNames(&a, "runs"); len(got) != 3 {
		t.Errorf("upserts at the cap = %v, want 3 rows", got)
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.messages, "t/m1") })
	a = fx.catchUp(t, viewAdmin, "store", 0)
	wantFull(t, &a, a.epoch, 2)
	a = fx.catchUp(t, viewAdmin, "store", 1)
	if wantPartial(t, &a, 2); !slices.Equal(rowNames(&a, "messages"), []string{"t/m1"}) {
		t.Errorf("since 1 = %+v, want the one message", a)
	}
}

func TestCatchUpFullPastMaxAnswer(t *testing.T) {
	// Each row encodes as {"name":"<30 bytes>"}, 41 bytes, plus 1 per row.
	fx := newFixture(t, fixtureOptions{storeRetention: 100, maxAnswer: 100})
	name := func(c string) string { return strings.Repeat(c, 30) }
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, name("a"), name("b")) })
	a := fx.catchUp(t, viewAdmin, "store", 0)
	wantPartial(t, &a, 1)
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, name("c")) })
	a = fx.catchUp(t, viewAdmin, "store", 0)
	wantFull(t, &a, a.epoch, 2)

	update(t, fx.store, func(tx *bolttable.Tx) error { return del(tx, fx.runs, name("a"), name("b"), name("c")) })
	a = fx.catchUp(t, viewAdmin, "store", 2)
	if wantPartial(t, &a, 3); len(a.removed["runs"]) != 3 {
		t.Errorf("three removed keys (32 bytes each) = %+v, want them answered", a)
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, name("d")) })
	a = fx.catchUp(t, viewAdmin, "store", 2)
	wantFull(t, &a, a.epoch, 4)
}

func TestCatchUpFullCarriesCurrentEpoch(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	epoch := fx.feed.stateOf(t, viewAdmin, "store").epoch
	a, err := fx.feed.catchUp(t.Context(), viewAdmin, &catchUpRequest{source: "store", epoch: strings.Repeat("0", 32)})
	if err != nil {
		t.Fatal(err)
	}
	wantFull(t, &a, epoch, 1)

	if err := fx.store.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	now := fx.feed.stateOf(t, viewAdmin, "store").epoch
	a, err = fx.feed.catchUp(t.Context(), viewAdmin, &catchUpRequest{source: "store", epoch: epoch, since: 1})
	if err != nil {
		t.Fatal(err)
	}
	if wantFull(t, &a, now, 0); now == epoch {
		t.Error("the epoch did not change at the reopen")
	}
}

func TestCatchUpSignalsMarksAndSynthetic(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.budgets, "b1", "b2") })
	update(t, fx.store, func(tx *bolttable.Tx) error { tx.Mark("alert"); return nil })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.messages, "t1/m1") })

	a := fx.catchUp(t, viewAdmin, "store", 0)
	if !slices.Equal(a.signals, []string{"alerts", "budgets", "threads"}) {
		t.Errorf("signals = %v, want [alerts budgets threads]", a.signals)
	}
	if got := rowNames(&a, "messages"); !slices.Equal(got, []string{"t1/m1"}) || len(a.upserts) != 1 {
		t.Errorf("upserts = %v, want only messages [t1/m1]", a.upserts)
	}
	if a = fx.catchUp(t, viewAdmin, "store", 0, "budgets"); !slices.Equal(a.signals, []string{"budgets"}) || len(a.upserts) != 0 {
		t.Errorf("kinds=budgets: signals %v upserts %v, want [budgets] and none", a.signals, a.upserts)
	}
	if a = fx.catchUp(t, viewAdmin, "store", 0, "runs"); len(a.signals) != 0 {
		t.Errorf("kinds=runs: signals %v, want none", a.signals)
	}
	if a = fx.catchUp(t, viewRead, "store", 0); !slices.Equal(a.signals, []string{"threads"}) {
		t.Errorf("read view: signals %v, want only [threads], the one signal kind it holds", a.signals)
	}
}

func TestCatchUpRevIsHighestMappedAtHead(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	v, s := fx.feed.views[viewAdmin], fx.feed.byName["store"]
	asked, err := s.asked(v, nil)
	if err != nil {
		t.Fatal(err)
	}
	epoch := fx.feed.stateOf(t, viewAdmin, "store").epoch
	var a catchUpAnswer
	err = fx.store.View(t.Context(), func(r *bolttable.ReadTx) error {
		// A commit after the read began moves the view past the read's head.
		done := make(chan error)
		go func() {
			done <- fx.store.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })
		}()
		if err := <-done; err != nil {
			return err
		}
		if got := fx.feed.stateOf(t, viewAdmin, "store").rev; got != 2 {
			t.Fatalf("view rev after the second commit = %d, want 2", got)
		}
		var err error
		a, err = fx.feed.catchUpIn(r, v, s, asked, &catchUpRequest{source: "store", epoch: epoch})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	wantPartial(t, &a, 1)
	if got := rowNames(&a, "runs"); !slices.Equal(got, []string{"r1"}) {
		t.Errorf("upserts = %v, want [r1], what the read holds", got)
	}
	if b := fx.catchUp(t, viewAdmin, "store", 1); b.rev != 2 || !slices.Equal(rowNames(&b, "runs"), []string{"r2"}) {
		t.Errorf("the next catch-up from %d = %+v, want rev 2 with r2", a.rev, b)
	}
	err = fx.store.View(t.Context(), func(r *bolttable.ReadTx) error {
		a, err = fx.feed.catchUpIn(r, v, s, asked, &catchUpRequest{source: "store", epoch: epoch, since: 2})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if wantPartial(t, &a, 2); len(a.upserts) != 0 {
		t.Errorf("since the head: %+v, want nothing", a)
	}
}

func TestCatchUpSubjectCountedOnce(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100, maxSubjects: 2})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return fx.runs.Put(tx, []byte("r1"), &row{Name: "r1 again"}) })
	update(t, fx.store, func(tx *bolttable.Tx) error {
		if err := del(tx, fx.runs, "r1"); err != nil {
			return err
		}
		return fx.runs.Put(tx, []byte("r1"), &row{Name: "r1 last"})
	})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.budgets, "b1", "b2", "b3", "b4") })
	update(t, fx.store, func(tx *bolttable.Tx) error { tx.Touch(threadSubject("t9")); return nil })

	a := fx.catchUp(t, viewAdmin, "store", 0)
	wantPartial(t, &a, 6)
	if got := rowNames(&a, "runs"); !slices.Equal(got, []string{"r1 last", "r2"}) {
		t.Errorf("runs = %v, want [r1 last r2], each row once at its newest", got)
	}
	if !slices.Equal(a.signals, []string{"budgets", "threads"}) {
		t.Errorf("signals = %v, want [budgets threads], counted against no cap", a.signals)
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r3") })
	a = fx.catchUp(t, viewAdmin, "store", 0)
	wantFull(t, &a, a.epoch, 7)
}

func TestRecreateAnswersFullThroughMaxSubjects(t *testing.T) {
	// One commit that deletes and rewrites every row, as an app rebuilding a
	// table does, moves the revision by one and touches every subject.
	recreate := func(t *testing.T, rows int) (*fixture, catchUpAnswer) {
		t.Helper()
		fx := newFixture(t, fixtureOptions{storeRetention: 100, maxSubjects: 100})
		keys := make([]string, rows)
		for i := range keys {
			keys[i] = fmt.Sprintf("r%03d", i)
		}
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, keys...) })
		update(t, fx.store, func(tx *bolttable.Tx) error {
			if err := del(tx, fx.runs, keys...); err != nil {
				return err
			}
			for _, k := range keys {
				if err := fx.runs.Put(tx, []byte(k), &row{Name: k + " new"}); err != nil {
					return err
				}
			}
			return nil
		})
		return fx, fx.catchUp(t, viewAdmin, "store", 1)
	}
	t.Run("past the cap", func(t *testing.T) {
		_, a := recreate(t, 150)
		wantFull(t, &a, a.epoch, 2)
	})
	t.Run("within the cap", func(t *testing.T) {
		_, a := recreate(t, 60)
		wantPartial(t, &a, 2)
		got := rowNames(&a, "runs")
		if len(got) != 60 || got[0] != "r000 new" || got[59] != "r059 new" || len(a.removed) != 0 {
			t.Errorf("upserts %d (%v ... ) removed %v, want 60 rewritten rows, each once, and no removal", len(got), got[:min(len(got), 2)], a.removed)
		}
	})
}

func TestCatchUpPagesAgree(t *testing.T) {
	const commits, keys = 2600, 1800
	fx := newFixture(t, fixtureOptions{storeRetention: 5000})
	batch(t, fx.store, commits, func(tx *bolttable.Tx, i int) error {
		return fx.runs.Put(tx, fmt.Appendf(nil, "r%d", i%keys), &row{Name: fmt.Sprintf("v%d", i)})
	})
	a := fx.catchUp(t, viewAdmin, "store", 0, "runs")
	wantPartial(t, &a, commits)

	// The same answer from one read of the whole log.
	var want []string
	if err := fx.store.View(t.Context(), func(r *bolttable.ReadTx) error {
		page, err := r.Since(fx.feed.stateOf(t, viewAdmin, "store").revs[0], 10*commits)
		if err != nil || page.More || page.Full {
			return fmt.Errorf("one read: more %v full %v: %w", page.More, page.Full, err)
		}
		seen := map[string]bool{}
		for _, ch := range page.Changes {
			for _, s := range ch.Subjects {
				k, err := fx.runs.Key(s)
				if err != nil || seen[string(k)] {
					continue
				}
				seen[string(k)] = true
				v, _, err := fx.runs.Get(r, k)
				if err != nil {
					return err
				}
				want = append(want, v.Name)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := rowNames(&a, "runs"); !slices.Equal(got, want) {
		t.Errorf("paged answer (%d rows) differs from one read (%d rows)", len(got), len(want))
	}
}

// batch commits n changes on live through concurrent Batch calls, each with
// its own revision, sharing fsyncs.
func batch(t testing.TB, live *bolttable.Live, n int, fn func(*bolttable.Tx, int) error) {
	t.Helper()
	const workers = 64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Go(func() {
			for i := w; i < n; i += workers {
				if err := live.Batch(t.Context(), func(tx *bolttable.Tx) error { return fn(tx, i) }); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestRowsKindSameAcrossShapes(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1", "r2", "r3") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.messages, "t1/m1", "t2/m2") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return del(tx, fx.runs, "r2") })
	read := fx.catchUp(t, viewRead, "store", 0, "runs", "messages")
	admin := fx.catchUp(t, viewAdmin, "store", 0, "runs", "messages")
	for name, pair := range map[string][2]any{"upserts": {read.upserts, admin.upserts}, "removed": {read.removed, admin.removed}} {
		a, err := json.Marshal(pair[0])
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(pair[1])
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(a, b) || len(a) < 10 {
			t.Errorf("%s: read view %s, admin view %s, want the same bytes", name, a, b)
		}
	}
	if read.epoch == admin.epoch {
		t.Error("the two views answered one epoch")
	}
}

// pickyKey is a string key codec that refuses to parse the key "bad".
type pickyKey struct{}

func (pickyKey) Version() uint32                       { return 1 }
func (pickyKey) AppendKey(dst []byte, k string) []byte { return append(dst, k...) }
func (pickyKey) ParseKey(b []byte) (string, error) {
	if string(b) == "bad" {
		return "", errors.New("refused")
	}
	return string(b), nil
}

func TestCatchUpUnparsableKeyIsCorrupt(t *testing.T) {
	schema := bolttable.NewSchema("store")
	tb, err := bolttable.Define(namespace(t, schema), 0x01, "jobs", pickyKey{}, bolttable.JSON[row](1), bolttable.TableOptions{})
	if err != nil {
		t.Fatal(err)
	}
	logs := &logBuffer{}
	feed, err := newTestFeed(engineConfig{
		sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: []Kind{
			Rows("jobs", tb, func(k string) string { return k }, func(_ *bolttable.ReadTx, _ string, r *row) (row, error) { return *r, nil }),
		}})},
		views:  []viewSpec{{kinds: []string{"jobs"}}},
		logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	fx := &fixture{feed: feed, logs: logs}
	live := fx.open(t, "store", schema, bolttable.Options{Retention: 100})
	bad := bolttable.Subject(append([]byte{tb.Prefix()}, "bad"...))
	update(t, live, func(tx *bolttable.Tx) error {
		if err := tb.Put(tx, "ok", &row{Name: "ok"}); err != nil {
			return err
		}
		// Touch checks only the prefix, so the log holds a key the table's
		// codec refuses.
		tx.Touch(bad)
		return tb.Put(tx, "fine", &row{Name: "fine"})
	})
	a, err := feed.catchUp(t.Context(), 0, &catchUpRequest{source: "store", epoch: feed.stateOf(t, 0, "store").epoch})
	if !errors.Is(err, bolttable.ErrCorrupt) {
		t.Fatalf("catch-up = %+v, %v; want an error matching ErrCorrupt", a, err)
	}
	if a.upserts != nil || a.full {
		t.Errorf("answer beside the error = %+v, want none", a)
	}
	subject := hex.EncodeToString(bad)
	if n := logs.count("level=ERROR", "kind=jobs", "subject="+subject, "jobs"); n != 1 {
		t.Errorf("ERROR lines naming the kind and subject %s = %d, want 1; log:\n%s", subject, n, logs)
	}
}

func TestCatchUpRefusals(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	cases := []struct {
		name, source string
		view         int
		kinds        []string
		field, code  string
	}{
		{"undeclared source", "other", viewAdmin, nil, "source", codeMalformed},
		{"unlogged source", "live", viewAdmin, nil, "source", codeMalformed},
		{"source the view holds no kind of", "settings", viewRead, nil, "source", codeForbidden},
		{"kind the view does not hold", "store", viewRead, []string{"runs", "budgets"}, "kinds", codeForbidden},
		{"kind of another source", "store", viewAdmin, []string{"settings"}, "kinds", codeForbidden},
		{"undeclared kind", "store", viewAdmin, []string{"nope"}, "kinds", codeForbidden},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := fx.feed.catchUp(t.Context(), c.view, &catchUpRequest{source: c.source, kinds: c.kinds})
			var bf *fieldError
			if !errors.As(err, &bf) || bf.field != c.field || bf.code != c.code {
				t.Errorf("catch-up = %v, want field %s refused %s", err, c.field, c.code)
			}
		})
	}
	t.Run("view out of range", func(t *testing.T) {
		if _, err := fx.feed.catchUp(t.Context(), len(fx.feed.views), &catchUpRequest{source: "store"}); err == nil {
			t.Error("catch-up of a view the feed has none of = nil error")
		}
	})
	t.Run("source before its first open", func(t *testing.T) {
		f, _, _ := newFixtureFeed(t)
		_ = f.OnCommit("store")
		if _, err := f.catchUp(t.Context(), 0, &catchUpRequest{source: "store"}); !errors.Is(err, errNotStarted) {
			t.Errorf("catch-up before Start = %v, want errNotStarted", err)
		}
	})
}
