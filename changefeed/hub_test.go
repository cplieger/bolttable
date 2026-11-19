package changefeed

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
	"github.com/cplieger/go/sse/v2/ssetest"
)

// changed decodes f as a changed frame, failing the test when it is not one
// or when feedwire would not write exactly its bytes.
func changed(t *testing.T, f ssetest.Frame) feedwire.Changed {
	t.Helper()
	if f.Event != "changed" {
		t.Fatalf("frame %+v, want a changed frame", f)
	}
	c, err := feedwire.DecodeChanged([]byte(f.Data))
	if err != nil {
		t.Fatalf("DecodeChanged(%s): %v", f.Data, err)
	}
	again, err := feedwire.EncodeChanged(c)
	if err != nil || !bytes.Equal(again, []byte(f.Data)) {
		t.Errorf("EncodeChanged of the decoded frame = %s, %v; want the frame's bytes %s", again, err, f.Data)
	}
	return c
}

func wantChanged(t *testing.T, s *stream, want feedwire.Changed) {
	t.Helper()
	got := changed(t, s.next(t))
	if got.Source != want.Source || got.Epoch != want.Epoch || got.Rev != want.Rev || !slices.Equal(got.Kinds, want.Kinds) {
		t.Errorf("changed frame %+v, want %+v", got, want)
	}
}

func TestFramesAreFeedwireEncoded(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100, settingsRetention: 100})
	admin := fx.connect(t, viewAdmin, "")
	read := fx.connect(t, viewRead, "")

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.messages, "t1/m1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { tx.Mark("alert"); return nil })
	fx.feed.Bump("live", "queue", "pool")
	update(t, fx.settings, func(tx *bolttable.Tx) error { return put(tx, fx.prefs, "theme") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })

	a := func(source string) string { return fx.feed.stateOf(t, viewAdmin, source).epoch }
	for _, want := range []feedwire.Changed{
		{Source: "store", Epoch: a("store"), Rev: 1, Kinds: []string{"runs"}},
		{Source: "store", Epoch: a("store"), Rev: 2, Kinds: []string{"messages", "threads"}},
		{Source: "store", Epoch: a("store"), Rev: 3, Kinds: []string{"alerts"}},
		{Source: "live", Epoch: a("live"), Rev: 1, Kinds: []string{"pool", "queue"}},
		{Source: "settings", Epoch: a("settings"), Rev: 1, Kinds: []string{"settings"}},
		{Source: "store", Epoch: a("store"), Rev: 4, Kinds: []string{"runs"}},
	} {
		wantChanged(t, admin, want)
	}
	r := fx.feed.stateOf(t, viewRead, "store").epoch
	for _, want := range []feedwire.Changed{
		{Source: "store", Epoch: r, Rev: 1, Kinds: []string{"runs"}},
		{Source: "store", Epoch: r, Rev: 2, Kinds: []string{"messages", "threads"}},
		{Source: "store", Epoch: r, Rev: 3, Kinds: []string{"runs"}},
	} {
		wantChanged(t, read, want)
	}
	// connect decoded each stream's own listening frame; an open's follows.
	if err := fx.store.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantOpenListening(t, admin, "store", a("store"))
	wantOpenListening(t, read, "store", fx.feed.stateOf(t, viewRead, "store").epoch)
}

func TestAppEventReachesOnlyItsViews(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	read := fx.connect(t, viewRead, "")
	admin := fx.connect(t, viewAdmin, "")
	if err := fx.feed.Publish("frame_admin", []byte(`{"track":"admin"}`)); err != nil {
		t.Fatal(err)
	}
	if err := fx.feed.Publish("frame", []byte(`{"track":"all"}`)); err != nil {
		t.Fatal(err)
	}
	if got := read.next(t); got.Event != "frame" || got.Data != `{"track":"all"}` {
		t.Errorf("read stream's first frame %+v, want frame {\"track\":\"all\"}", got)
	}
	for _, want := range []string{"frame_admin", "frame"} {
		if got := admin.next(t); got.Event != want {
			t.Errorf("admin stream frame %+v, want %s", got, want)
		}
	}
	// Each hub holds first the opens' listening frames, one per source of
	// its view: the store for read; the store and the settings for admin.
	if got := fx.feed.heads(); !slices.Equal(got, []uint64{1 + 1, 2 + 2}) {
		t.Errorf("hub heads %v, want [2 4]", got)
	}
}

func TestPublishRefusesUndeclaredAndOversized(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	// The largest frame sse writes for "frame": the longest id line, the
	// event line, data lines and the closing blank line.
	room := sse.MaxFrameBytes - len("id: 0123456789abcdef:9007199254740991\n") - len("event: frame\n") - len("\n")
	oneLine := strings.Repeat("a", room-len("data: \n"))
	twoLines := strings.Repeat("a", room-2*len("data: \n")-1) + "\r\nb"

	for _, c := range []struct {
		name, event, data string
		is                error
	}{
		{"undeclared", "chart", "{}", nil},
		{"the feed's changed", "changed", "{}", nil},
		{"not UTF-8", "frame", "\xff", sse.ErrInvalidUTF8},
		{"one line a byte over", "frame", oneLine + "a", sse.ErrFrameTooLarge},
		{"CRLF lines a byte over", "frame", "a" + twoLines, sse.ErrFrameTooLarge},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := fx.feed.heads()
			err := fx.feed.Publish(c.event, []byte(c.data))
			if err == nil || (c.is != nil && !errors.Is(err, c.is)) {
				t.Errorf("Publish = %v, want an error matching %v", err, c.is)
			}
			if got := fx.feed.heads(); !slices.Equal(got, before) {
				t.Errorf("hub heads %v after a refusal, want %v", got, before)
			}
		})
	}
	for _, c := range []struct{ name, data string }{
		{"one line at the cap", oneLine},
		{"CRLF lines at the cap", twoLines},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := fx.feed.heads()
			if err := fx.feed.Publish("frame", []byte(c.data)); err != nil {
				t.Fatalf("Publish = %v, want nil", err)
			}
			if got := fx.feed.heads(); got[0] != before[0]+1 || got[1] != before[1]+1 {
				t.Errorf("hub heads %v, want each one past %v", got, before)
			}
		})
	}
}

func TestPublishKeepsItsOwnCopy(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	data := []byte(`{"n":1}`)
	if err := fx.feed.Publish("frame", data); err != nil {
		t.Fatal(err)
	}
	copy(data, `{"n":2}`)
	for i, v := range fx.feed.views {
		got := v.hub.Snapshot()
		if n := len(got); n == 0 || got[n-1].Event.Name != "frame" || string(got[n-1].Event.Data) != `{"n":1}` {
			t.Errorf("view %d replay %+v, want the frame last, its data as published", i, got)
		}
	}
}

// wantReset reads the sse:reset frame of reason and the stream's end.
func wantReset(t *testing.T, s *stream, reason string) {
	t.Helper()
	if got := s.next(t); got.Event != "sse:reset" || got.Data != `{"reason":"`+reason+`"}` {
		t.Errorf("frame %+v, want sse:reset %s", got, reason)
	}
	if !s.ended(t) {
		t.Error("stream still open after its reset")
	}
}

// wantRefused checks a stream request of view is answered status with a
// body naming code.
func wantRefused(t *testing.T, fx *fixture, view string, status int, code string) {
	t.Helper()
	a := fx.refused(t, http.Header{viewHeader: {view}})
	if a.status != status || !strings.Contains(a.body, code) {
		t.Errorf("stream request: %d %s, want %d naming %s", a.status, a.body, status, code)
	}
	if strings.HasPrefix(a.contentType, "text/event-stream") {
		t.Errorf("refusal Content-Type %q, want no stream", a.contentType)
	}
}

func TestShutdownEndsEveryHub(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	read := fx.connect(t, viewRead, "")
	admin := fx.connect(t, viewAdmin, "")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := fx.feed.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown = %v", err)
	}
	wantReset(t, read, "shutdown")
	wantReset(t, admin, "shutdown")
	wantRefused(t, fx, "0", http.StatusServiceUnavailable, "sse_unavailable")

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	if err := fx.feed.Publish("frame", []byte("{}")); err != nil {
		t.Errorf("Publish after Shutdown = %v, want the frame dropped", err)
	}
	if n := fx.logs.count("level=ERROR"); n != 0 {
		t.Errorf("ERROR lines after Shutdown = %d, want 0; log:\n%s", n, fx.logs)
	}
}

func TestQuiesceResetsAndResumeRebuilds(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	old := fx.connect(t, viewRead, "")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	epoch := fx.feed.stateOf(t, viewRead, "store").epoch
	wantChanged(t, old, feedwire.Changed{Source: "store", Epoch: epoch, Rev: 1, Kinds: []string{"runs"}})

	resume1, err := fx.feed.quiesce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	wantReset(t, old, "shutdown")
	wantRefused(t, fx, "0", http.StatusServiceUnavailable, "maintenance")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })
	if got := fx.feed.stateOf(t, viewRead, "store"); got.rev != 2 {
		t.Errorf("view revision during maintenance = %d, want 2", got.rev)
	}

	resume2, err := fx.feed.quiesce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	resume1()
	resume1()
	wantRefused(t, fx, "0", http.StatusServiceUnavailable, "maintenance")
	held := fx.feed.heads()
	if err := fx.feed.Publish("frame", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if got := fx.feed.heads(); !slices.Equal(got, held) {
		t.Errorf("hub heads %v after a Publish while a quiesce holds, want %v", got, held)
	}
	resume2()

	fresh := fx.connect(t, viewRead, "")
	if fresh.hello.Epoch == old.hello.Epoch || fresh.hello.Head != 0 {
		t.Errorf("hello after resume: epoch %s head %d, want a new hub (was %s) at 0", fresh.hello.Epoch, fresh.hello.Head, old.hello.Epoch)
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r3") })
	wantChanged(t, fresh, feedwire.Changed{Source: "store", Epoch: epoch, Rev: 3, Kinds: []string{"runs"}})
	if n := fx.logs.count("level=ERROR"); n != 0 {
		t.Errorf("ERROR lines = %d, want 0; log:\n%s", n, fx.logs)
	}
}

func TestQuiesceEndedContextHoldsNothing(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	resume, err := fx.feed.quiesce(ctx)
	if !errors.Is(err, context.Canceled) || resume != nil {
		t.Errorf("quiesce of an ended context = %v, %v; want context.Canceled and no resume", resume != nil, err)
	}
	fx.connect(t, viewRead, "")
}

func TestResumeAfterShutdownBuildsNoHub(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	resume, err := fx.feed.quiesce(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	shutdown(t, fx.feed)
	resume()
	wantRefused(t, fx, "0", http.StatusServiceUnavailable, "sse_unavailable")
}

func TestNewRefusesStreamGaps(t *testing.T) {
	t.Run("no stream hooks", func(t *testing.T) {
		_, err := newFeed(&engineConfig{sources: []sourceSpec{unlogged("live", "queue")}})
		wantRefusal(t, err, "view lookup", "refusal writer")
	})
	t.Run("an undeclared app event", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{
			sources: []sourceSpec{unlogged("live", "queue")},
			views:   []viewSpec{{kinds: []string{"queue"}, events: []string{"frame", "chart"}}},
			events:  []string{"frame"},
		})
		wantRefusal(t, err, "view 0", `"chart"`)
	})
	t.Run("hub options sse refuses", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{
			sources:    []sourceSpec{unlogged("live", "queue")},
			views:      []viewSpec{{kinds: []string{"queue"}}},
			hubOptions: []sse.Option{sse.WithReplay(8)},
		})
		if !errors.Is(err, sse.ErrConfig) {
			t.Errorf("newFeed = %v, want an error matching sse.ErrConfig", err)
		}
	})
}
