package changefeed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
	"github.com/cplieger/go/sse/v2/ssetest"
)

// wantListening checks a listening frame against want, sources in order.
func wantListening(t *testing.T, got, want feedwire.Listening) {
	t.Helper()
	same := got.Wire == want.Wire && len(got.Sources) == len(want.Sources)
	for i := 0; same && i < len(got.Sources); i++ {
		g, w := got.Sources[i], want.Sources[i]
		same = g.Source == w.Source && g.Epoch == w.Epoch && maps.Equal(g.Floors, w.Floors)
	}
	if !same {
		t.Errorf("listening frame %+v, want %+v", got, want)
	}
}

// wantOpenListening reads s's next frame as the listening frame a source's
// open publishes: an id, no wire, the source alone at epoch with no floor.
func wantOpenListening(t *testing.T, s *stream, source, epoch string) {
	t.Helper()
	f := s.next(t)
	l, err := decodeListening(f)
	if err != nil {
		t.Fatal(err)
	}
	if f.ID == "" {
		t.Errorf("open's listening frame %+v has no id", f)
	}
	wantListening(t, l, feedwire.Listening{Sources: []feedwire.ListeningSource{{Source: source, Epoch: epoch, Floors: map[string]uint64{}}}})
}

func (fx *fixture) epoch(t *testing.T, view int, source string) string {
	t.Helper()
	return fx.feed.stateOf(t, view, source).epoch
}

func TestListeningFirstAfterHelloAndReplay(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100, settingsRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	update(t, fx.settings, func(tx *bolttable.Tx) error { return put(tx, fx.prefs, "theme") })
	fx.feed.Bump("live", "queue")
	update(t, fx.store, func(tx *bolttable.Tx) error { tx.Mark("alert"); return nil })

	t.Run("fresh read", func(t *testing.T) {
		s := fx.connect(t, viewRead, "")
		if len(s.replay) != 0 || s.header.Get("Wire-Version") != testWire {
			t.Errorf("fresh stream: replay %+v, Wire-Version %q; want none and %s", s.replay, s.header.Get("Wire-Version"), testWire)
		}
		wantListening(t, s.listening, feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{
			{Source: "store", Epoch: fx.epoch(t, viewRead, "store"), Floors: map[string]uint64{"runs": 1}},
		}})
	})
	t.Run("fresh admin", func(t *testing.T) {
		s := fx.connect(t, viewAdmin, "")
		wantListening(t, s.listening, feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{
			{Source: "store", Epoch: fx.epoch(t, viewAdmin, "store"), Floors: map[string]uint64{"runs": 1, "alerts": 2}},
			{Source: "settings", Epoch: fx.epoch(t, viewAdmin, "settings"), Floors: map[string]uint64{"settings": 1}},
			{Source: "live", Epoch: fx.epoch(t, viewAdmin, "live"), Floors: map[string]uint64{"queue": 1}},
		}})
	})
	t.Run("no Wire-Version", func(t *testing.T) {
		s := fx.connectWith(t, http.Header{viewHeader: {"0"}, wireHeader: {noWire}})
		if s.listening.Wire != "" || len(s.listening.Sources) != 1 {
			t.Errorf("listening frame %+v, want no wire and the store", s.listening)
		}
	})
	t.Run("another Wire-Version", func(t *testing.T) {
		s := fx.connectWith(t, http.Header{viewHeader: {"0"}, wireHeader: {"0123456789abcdef"}})
		if s.listening.Wire != "0123456789abcdef" || s.header.Get("Wire-Version") != s.listening.Wire {
			t.Errorf("listening wire %q, response Wire-Version %q; want both 0123456789abcdef", s.listening.Wire, s.header.Get("Wire-Version"))
		}
	})
	t.Run("resumed", func(t *testing.T) {
		live := fx.connect(t, viewRead, "")
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })
		id := live.next(t).ID
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r3") })
		epoch := fx.epoch(t, viewRead, "store")

		s := fx.connect(t, viewRead, id)
		if s.hello.Verdict != sse.VerdictResumed || len(s.replay) != 1 {
			t.Fatalf("resume: verdict %s, replay %+v; want resumed with one frame", s.hello.Verdict, s.replay)
		}
		if got := changed(t, s.replay[0]); got.Rev != 3 {
			t.Errorf("replayed frame at rev %d, want 3", got.Rev)
		}
		wantListening(t, s.listening, feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{
			{Source: "store", Epoch: epoch, Floors: map[string]uint64{"runs": 3}},
		}})
	})
}

func TestStreamRefusesWireFeedwireCannotWrite(t *testing.T) {
	for _, wire := range []string{"3F9A0C1D2E4B5A67", "3f9a0c1d2e4b5a6", "3f9a0c1d2e4b5a67a"} {
		t.Run(wire, func(t *testing.T) {
			fx := newFixture(t, fixtureOptions{})
			a := fx.refused(t, http.Header{viewHeader: {"0"}, wireHeader: {wire}})
			if a.status != http.StatusInternalServerError || a.body != "internal_error\n" {
				t.Errorf("stream request: %d %q, want 500 internal_error", a.status, a.body)
			}
			if n := fx.logs.count("level=ERROR", "Wire-Version"); n != 1 {
				t.Errorf("ERROR lines naming Wire-Version = %d, want 1; log:\n%s", n, fx.logs)
			}
		})
	}
}

func TestOpenHookListeningBeforeNewEpochFrames(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100, settingsRetention: 100})

	t.Run("first open", func(t *testing.T) {
		for _, c := range []struct {
			name    string
			view    int
			sources []string
		}{
			{"read", viewRead, []string{"store"}},
			{"admin", viewAdmin, []string{"store", "settings"}},
		} {
			snap := fx.feed.views[c.view].hub.Snapshot()
			if len(snap) != len(c.sources) {
				t.Fatalf("%s hub replay %+v, want one listening frame per source %v", c.name, snap, c.sources)
			}
			for i, source := range c.sources {
				l, err := decodeListening(ssetest.Frame{Event: snap[i].Event.Name, Data: string(snap[i].Event.Data)})
				if err != nil {
					t.Fatal(err)
				}
				wantListening(t, l, feedwire.Listening{Sources: []feedwire.ListeningSource{
					{Source: source, Epoch: fx.epoch(t, c.view, source), Floors: map[string]uint64{}},
				}})
			}
		}
	})

	read := fx.connect(t, viewRead, "")
	admin := fx.connect(t, viewAdmin, "")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	before := fx.epoch(t, viewRead, "store")
	id := read.next(t).ID
	admin.next(t)
	if err := fx.store.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })

	t.Run("reopen on every view", func(t *testing.T) {
		for _, c := range []struct {
			s    *stream
			name string
			view int
		}{{read, "read", viewRead}, {admin, "admin", viewAdmin}} {
			epoch := fx.epoch(t, c.view, "store")
			if epoch == before {
				t.Errorf("%s store epoch unchanged by the swap", c.name)
			}
			wantOpenListening(t, c.s, "store", epoch)
			wantChanged(t, c.s, feedwire.Changed{Source: "store", Epoch: epoch, Rev: 1, Kinds: []string{"runs"}})
		}
	})
	t.Run("a resume replays it", func(t *testing.T) {
		epoch := fx.epoch(t, viewRead, "store")
		s := fx.connect(t, viewRead, id)
		if s.hello.Verdict != sse.VerdictResumed || len(s.replay) != 2 {
			t.Fatalf("resume: verdict %s, replay %+v; want resumed with two frames", s.hello.Verdict, s.replay)
		}
		l, err := decodeListening(s.replay[0])
		if err != nil {
			t.Fatal(err)
		}
		wantListening(t, l, feedwire.Listening{Sources: []feedwire.ListeningSource{{Source: "store", Epoch: epoch, Floors: map[string]uint64{}}}})
		if got := changed(t, s.replay[1]); got.Epoch != epoch || got.Rev != 1 {
			t.Errorf("replayed frame %+v, want rev 1 of epoch %s", got, epoch)
		}
		wantListening(t, s.listening, feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{
			{Source: "store", Epoch: epoch, Floors: map[string]uint64{"runs": 1}},
		}})
	})
	t.Run("a view holding none of the source hears nothing", func(t *testing.T) {
		heads := fx.feed.heads()
		if err := fx.settings.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		wantOpenListening(t, admin, "settings", fx.epoch(t, viewAdmin, "settings"))
		if got := fx.feed.heads(); got[viewRead] != heads[viewRead] || got[viewAdmin] != heads[viewAdmin]+1 {
			t.Errorf("hub heads %v after the settings swap, want the read hub at %d and the admin hub one past %d", got, heads[viewRead], heads[viewAdmin])
		}
	})
}

func TestLateStartPublishesListening(t *testing.T) {
	fx := newFixture(t, fixtureOptions{lateSettings: true, settingsRetention: 100})
	admin := fx.connect(t, viewAdmin, "")
	wantListening(t, admin.listening, feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{
		{Source: "store", Epoch: fx.epoch(t, viewAdmin, "store"), Floors: map[string]uint64{}},
		{Source: "live", Epoch: fx.epoch(t, viewAdmin, "live"), Floors: map[string]uint64{}},
	}})
	readHead := fx.feed.heads()[viewRead]

	fx.openSettings(t)
	epoch := fx.epoch(t, viewAdmin, "settings")
	wantOpenListening(t, admin, "settings", epoch)
	update(t, fx.settings, func(tx *bolttable.Tx) error { return put(tx, fx.prefs, "theme") })
	wantChanged(t, admin, feedwire.Changed{Source: "settings", Epoch: epoch, Rev: 1, Kinds: []string{"settings"}})
	if got := fx.feed.heads()[viewRead]; got != readHead {
		t.Errorf("read hub head %d after the settings start, want %d", got, readHead)
	}

	later := fx.connect(t, viewAdmin, "")
	wantListening(t, later.listening, feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{
		{Source: "store", Epoch: fx.epoch(t, viewAdmin, "store"), Floors: map[string]uint64{}},
		{Source: "settings", Epoch: epoch, Floors: map[string]uint64{"settings": 1}},
		{Source: "live", Epoch: fx.epoch(t, viewAdmin, "live"), Floors: map[string]uint64{}},
	}})
}

// raceConnect opens one read-view stream while runs commits land and checks
// every commit above its listening floor reaches it as a frame, in order,
// for the two commits past the floor.
func raceConnect(url string) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, err := dial(ctx, url, http.Header{viewHeader: {strconv.Itoa(viewRead)}})
	if err != nil {
		return err
	}
	if len(s.listening.Sources) != 1 {
		return fmt.Errorf("listening frame %+v, want the store alone", s.listening)
	}
	src := s.listening.Sources[0]
	floor := src.Floors["runs"]
	for next := floor + 1; next <= floor+2; {
		f, err := s.read()
		if err != nil {
			return fmt.Errorf("floor %d, waiting for rev %d: %w", floor, next, err)
		}
		c, err := feedwire.DecodeChanged([]byte(f.Data))
		switch {
		case err != nil || f.Event != eventChanged:
			return fmt.Errorf("floor %d: frame %+v, want a changed frame (%v)", floor, f, err)
		case c.Epoch != src.Epoch:
			return fmt.Errorf("floor %d: frame of epoch %s, want %s", floor, c.Epoch, src.Epoch)
		case c.Rev <= floor:
		case c.Rev == next:
			next++
		default:
			return fmt.Errorf("floor %d: frame at rev %d, want %d: a commit above the floor never reached the stream", floor, c.Rev, next)
		}
	}
	return nil
}

func TestListeningRacingConnects(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	url := fx.srv.URL
	stop := make(chan struct{})
	var committer sync.WaitGroup
	committer.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := fx.store.Update(context.Background(), func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r"+strconv.Itoa(i)) }); err != nil {
				t.Error(err)
				return
			}
		}
	})

	const connects, workers = 1000, 16
	jobs := make(chan struct{})
	errs := make(chan error, connects)
	var failed atomic.Bool
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range jobs {
				if failed.Load() {
					continue
				}
				if err := raceConnect(url); err != nil {
					failed.Store(true)
					errs <- err
				}
			}
		})
	}
	for range connects {
		jobs <- struct{}{}
	}
	close(jobs)
	wg.Wait()
	close(stop)
	committer.Wait()
	close(errs)
	n := 0
	for err := range errs {
		if n++; n <= 10 {
			t.Error(err)
		}
	}
	if n > 0 {
		t.Errorf("%d connections missed a commit; the rest were skipped", n)
	}
}

// stallWriter is a stream response whose write of the listening frame
// blocks until release is closed or two seconds pass.
type stallWriter struct {
	header   http.Header
	entered  chan struct{}
	release  chan struct{}
	written  bytes.Buffer
	mu       sync.Mutex
	timedOut bool
}

func newStallWriter() *stallWriter {
	return &stallWriter{header: http.Header{}, entered: make(chan struct{}), release: make(chan struct{})}
}

func (w *stallWriter) Header() http.Header { return w.header }
func (*stallWriter) WriteHeader(int)       {}
func (*stallWriter) Flush()                {}

func (w *stallWriter) Write(p []byte) (int, error) {
	if bytes.HasPrefix(p, []byte("event: listening\n")) {
		close(w.entered)
		select {
		case <-w.release:
		case <-time.After(2 * time.Second):
			w.mu.Lock()
			w.timedOut = true
			w.mu.Unlock()
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written.Write(p)
}

func (w *stallWriter) state() (written string, timedOut bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written.String(), w.timedOut
}

// stall serves a stream of view to a stallWriter and waits until its hook
// is blocked writing the listening frame; cancel ends the stream and done
// closes once Serve returned.
func (fx *fixture) stall(t *testing.T, view int) (w *stallWriter, cancel func(), done <-chan struct{}) {
	t.Helper()
	w = newStallWriter()
	ctx, cancel := context.WithCancel(t.Context())
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/", http.NoBody)
	r.Header.Set(viewHeader, strconv.Itoa(view))
	served := make(chan struct{})
	go func() {
		defer close(served)
		fx.feed.Stream().ServeHTTP(w, r)
	}()
	select {
	case <-w.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the hook never wrote the listening frame")
	}
	return w, cancel, served
}

func TestHookStallDoesNotDelayUpdate(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	w, cancel, done := fx.stall(t, viewRead)
	defer func() { cancel(); <-done }()

	start := time.Now()
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	elapsed := time.Since(start)
	if _, timedOut := w.state(); timedOut {
		t.Errorf("Update returned after %v, once the stalled hook gave up; want it while the hook was blocked", elapsed)
	}
	close(w.release)
	eventually(t, "the commit's frame after the hook returns", func() bool {
		written, _ := w.state()
		return bytes.Contains([]byte(written), []byte("event: changed\n"))
	})
}

func TestQuiesceEndingDuringShutdownHoldsNothing(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	w, cancel, done := fx.stall(t, viewRead)
	defer cancel()

	ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	resume, err := fx.feed.quiesce(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || resume != nil {
		t.Errorf("quiesce past its deadline = %v, %v; want context.DeadlineExceeded and no resume", resume != nil, err)
	}
	close(w.release)
	<-done
	fx.connect(t, viewRead, "")
}
