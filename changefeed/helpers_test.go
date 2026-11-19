package changefeed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
	"github.com/cplieger/go/sse/v2/ssetest"
)

// Views of the fixture feed: read holds the rows of the store, admin every
// kind of every source.
const (
	viewRead = iota
	viewAdmin
)

var fixtureViews = []viewSpec{
	{kinds: []string{"runs", "messages", "threads"}, events: []string{"frame"}},
	{kinds: []string{"runs", "budgets", "messages", "threads", "alerts", "settings", "queue", "pool"}, events: []string{"frame", "frame_admin"}},
}

// fixtureEvents are the fixture's app events: frame for every view,
// frame_admin for the admin view.
var fixtureEvents = []string{"frame", "frame_admin"}

// fixtureHubOptions keep a replay, so a fresh hello reports a floor.
var fixtureHubOptions = []sse.Option{sse.WithReplay(64), sse.WithReplayTTL(2 * time.Minute)}

// viewHeader names a stream request's view index for the test views.
const viewHeader = "Test-View"

// testViewOf places a request in the view its viewHeader names; a request
// without one has the shape "test-unplaced", which no view holds.
func testViewOf(r *http.Request) (int, error) {
	v := r.Header.Get(viewHeader)
	if v == "" {
		return 0, errors.New(`shape "test-unplaced" matches no view`)
	}
	return strconv.Atoi(v)
}

// testRefuse answers code as the body, 503 for maintenance, 500 otherwise.
func testRefuse(w http.ResponseWriter, _ *http.Request, code string) {
	status := http.StatusInternalServerError
	if code == codeMaintenance {
		status = http.StatusServiceUnavailable
	}
	http.Error(w, code, status)
}

// newTestFeed is newFeed with the test stream hooks where c has none.
func newTestFeed(c engineConfig) (*Feed, error) {
	if c.viewOf == nil {
		c.viewOf = testViewOf
	}
	if c.refuse == nil {
		c.refuse = testRefuse
	}
	return newFeed(&c)
}

// fixture is a feed over two logged sources, store and settings, each on its
// own Live, and one unlogged source, live. The store has a Rows kind (runs,
// which also claims the mark rerun), a Signal kind (budgets), a silent
// activity table, a child table (messages) whose BeforeCommit names a
// synthetic parent claimed by threads, and a mark-only kind (alerts).
type fixture struct {
	feed     *Feed
	logs     *logBuffer
	srv      *httptest.Server
	store    *bolttable.Live
	settings *bolttable.Live

	runs, budgets, activity, messages *bolttable.Table[[]byte, row]
	prefs                             *bolttable.Table[[]byte, row]

	settingsSchema    *bolttable.Schema
	settingsRetention int
}

type fixtureOptions struct {
	views             []viewSpec
	storeRetention    int
	settingsRetention int
	maxSubjects       int
	maxAnswer         int
	hubOptions        []sse.Option // nil is fixtureHubOptions
	// lateSettings leaves the settings source unstarted until the test
	// calls openSettings.
	lateSettings bool
}

func newFixture(t testing.TB, o fixtureOptions) *fixture {
	t.Helper()
	if o.views == nil {
		o.views = fixtureViews
	}
	if o.hubOptions == nil {
		o.hubOptions = fixtureHubOptions
	}
	fx := &fixture{logs: &logBuffer{}, settingsRetention: o.settingsRetention}
	storeSchema := bolttable.NewSchema("store")
	ns := namespace(t, storeSchema)
	fx.runs = declare(t, ns, 0x01, "runs", false)
	fx.budgets = declare(t, ns, 0x02, "budgets", false)
	fx.activity = declare(t, ns, 0x03, "activity", true)
	fx.messages = declare(t, ns, 0x04, "messages", false)
	settingsSchema := bolttable.NewSchema("settings")
	fx.prefs = declare(t, namespace(t, settingsSchema), 0x01, "settings", false)
	fx.settingsSchema = settingsSchema

	feed, err := newTestFeed(engineConfig{
		sources: []sourceSpec{
			logged(Source{Name: "store", Schema: storeSchema, Kinds: []Kind{
				Rows("runs", fx.runs, keyString, viewRow).WithMarks("rerun"),
				Signal("budgets", fx.budgets),
				Rows("messages", fx.messages, keyString, viewRow),
				Signal("threads").WithSynthetic([]byte("thread:")),
				Signal("alerts").WithMarks("alert"),
			}}),
			logged(Source{Name: "settings", Schema: settingsSchema, Kinds: []Kind{Signal("settings", fx.prefs)}}),
			unlogged("live", "queue", "pool"),
		},
		views:       o.views,
		events:      fixtureEvents,
		hubOptions:  o.hubOptions,
		logger:      slog.New(slog.NewTextHandler(fx.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		maxSubjects: o.maxSubjects,
		maxAnswer:   o.maxAnswer,
	})
	if err != nil {
		t.Fatal(err)
	}
	fx.feed = feed
	fx.store = fx.open(t, "store", storeSchema, bolttable.Options{
		Retention:    o.storeRetention,
		BeforeCommit: WithParents(threadParents(fx.messages)),
	})
	if !o.lateSettings {
		fx.openSettings(t)
	}
	t.Cleanup(func() { shutdown(t, fx.feed) })
	fx.serve(t)
	return fx
}

// openSettings starts the settings source and opens its Live.
func (fx *fixture) openSettings(t testing.TB) {
	t.Helper()
	fx.settings = fx.open(t, "settings", fx.settingsSchema, bolttable.Options{Retention: fx.settingsRetention})
}

// shutdown shuts f down, failing the test past five seconds. It runs in
// cleanups, after t.Context is cancelled.
func shutdown(t testing.TB, f *Feed) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.Shutdown(ctx); err != nil {
		t.Errorf("Shutdown: %v", err)
	}
}

// eventually polls cond until it holds, failing the test with what after
// five seconds.
func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("after 5s: %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// open starts source on a new Live under the test's directory and opens it.
func (fx *fixture) open(t testing.TB, source string, s *bolttable.Schema, o bolttable.Options) *bolttable.Live {
	t.Helper()
	o.OnCommit = fx.feed.OnCommit(source)
	live, err := bolttable.NewLive(filepath.Join(t.TempDir(), source+".bolt"), s, o)
	if err != nil {
		t.Fatal(err)
	}
	if err := fx.feed.Start(source, live); err != nil {
		t.Fatal(err)
	}
	if err := live.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	return live
}

func update(t testing.TB, live *bolttable.Live, fn func(*bolttable.Tx) error) {
	t.Helper()
	if err := live.Update(t.Context(), fn); err != nil {
		t.Fatal(err)
	}
}

// viewState is a copy of one view's state for one source.
type viewState struct {
	epoch     string
	rev       uint64
	floors    map[string]uint64
	revs      []uint64 // the store revision of each mapped view revision, from first
	first     uint64   // the view revision of revs[0]
	exhausted bool
}

func (f *Feed) stateOf(t testing.TB, view int, source string) viewState {
	t.Helper()
	s := f.byName[source]
	if s == nil {
		t.Fatalf("no source %q", source)
	}
	v := f.views[view]
	v.mu.Lock()
	defer v.mu.Unlock()
	vs := v.at[s.index]
	if vs == nil {
		t.Fatalf("view %d holds no kind of source %q", view, source)
	}
	st := viewState{epoch: vs.epoch, rev: vs.rev, floors: map[string]uint64{}, first: vs.revs.first, exhausted: vs.exhausted}
	for i, fl := range vs.floors {
		if fl > 0 {
			st.floors[s.names[i]] = fl
		}
	}
	for i := range vs.revs.n {
		st.revs = append(st.revs, vs.revs.buf[(vs.revs.head+i)%len(vs.revs.buf)])
	}
	return st
}

func storeHead(t testing.TB, live *bolttable.Live) uint64 {
	t.Helper()
	var head uint64
	if err := live.View(t.Context(), func(r *bolttable.ReadTx) error {
		var err error
		head, err = r.Rev()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return head
}

// logBuffer is a log sink safe for the committing goroutines.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

// count answers how many log lines hold every one of parts.
func (l *logBuffer) count(parts ...string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for line := range strings.SplitSeq(l.b.String(), "\n") {
		all := line != ""
		for _, p := range parts {
			all = all && strings.Contains(line, p)
		}
		if all {
			n++
		}
	}
	return n
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// testWire is the Wire-Version the fixture's server sets on a stream
// response, as the binder does before the handler runs.
const testWire = "3f9a0c1d2e4b5a67"

// wireHeader replaces testWire on one request: its value is the response's
// Wire-Version, and noWire sets none.
const (
	wireHeader = "Test-Wire"
	noWire     = "none"
)

// serve starts the fixture's server over the feed's Stream, closed at the
// test's end before the feed shuts down.
func (fx *fixture) serve(t testing.TB) {
	t.Helper()
	stream := fx.feed.Stream()
	fx.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch wire := r.Header.Get(wireHeader); wire {
		case "":
			w.Header().Set("Wire-Version", testWire)
		case noWire:
		default:
			w.Header().Set("Wire-Version", wire)
		}
		stream.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		fx.srv.CloseClientConnections()
		fx.srv.Close()
	})
}

// send sends a stream request with header until ctx ends.
func send(ctx context.Context, url string, header http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header = header
	return http.DefaultClient.Do(req)
}

// answer is a stream request answered before any stream started.
type answer struct {
	contentType, body string
	status            int
}

// refused sends a stream request with header and reads its whole answer,
// failing the test when it is still streaming after five seconds.
func (fx *fixture) refused(t testing.TB, header http.Header) answer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	resp, err := send(ctx, fx.srv.URL, header)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("%d answer %q: %v", resp.StatusCode, body, err)
	}
	return answer{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: string(body)}
}

// stream is one open stream of a view: its response header, its hello, the
// frames replayed before its listening frame, that frame, and the frames
// after it.
type stream struct {
	header    http.Header
	frames    chan ssetest.Frame
	replay    []ssetest.Frame
	listening feedwire.Listening
	hello     sse.Hello
}

// connect opens a stream of view, resuming from lastID when it is not "",
// and reads up to its listening frame.
func (fx *fixture) connect(t testing.TB, view int, lastID string) *stream {
	t.Helper()
	h := http.Header{viewHeader: {strconv.Itoa(view)}}
	if lastID != "" {
		h.Set("Last-Event-ID", lastID)
	}
	return fx.connectWith(t, h)
}

// connectWith is connect with the request's whole header.
func (fx *fixture) connectWith(t testing.TB, h http.Header) *stream {
	t.Helper()
	s, err := dial(t.Context(), fx.srv.URL, h)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// dial opens a stream with header h until ctx ends and reads up to its
// listening frame, the first frame with no id, checking it is feedwire's
// encoding.
func dial(ctx context.Context, url string, h http.Header) (*stream, error) {
	resp, err := send(ctx, url, h) //nolint:bodyclose // the reading goroutine closes it
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return nil, fmt.Errorf("stream %v: %d %s", h, resp.StatusCode, body)
	}
	s := &stream{header: resp.Header, frames: make(chan ssetest.Frame, 1024)}
	// The request ends with ctx, which ends the read.
	go func() {
		defer close(s.frames)
		defer resp.Body.Close()
		fr := ssetest.NewFrameReader(resp.Body)
		for {
			got, err := fr.Read(1)
			if err != nil {
				return
			}
			if got[0].Event == "sse:keepalive" {
				continue
			}
			s.frames <- got[0]
		}
	}()
	if f, err := s.read(); err != nil || f.Event != ssetest.RetryEvent {
		return nil, fmt.Errorf("first frame %+v %v, want the retry field", f, err)
	}
	f, err := s.read()
	if err != nil || f.Event != "sse:hello" {
		return nil, fmt.Errorf("second frame %+v %v, want the hello", f, err)
	}
	if err := json.Unmarshal([]byte(f.Data), &s.hello); err != nil {
		return nil, err
	}
	for {
		f, err := s.read()
		if err != nil {
			return nil, fmt.Errorf("before the listening frame: %w", err)
		}
		if f.ID != "" {
			s.replay = append(s.replay, f)
			continue
		}
		if s.listening, err = decodeListening(f); err != nil {
			return nil, err
		}
		return s, nil
	}
}

// decodeListening decodes f as a listening frame, refusing one feedwire
// would not write exactly as its bytes.
func decodeListening(f ssetest.Frame) (feedwire.Listening, error) {
	if f.Event != "listening" {
		return feedwire.Listening{}, fmt.Errorf("frame %+v, want a listening frame", f)
	}
	l, err := feedwire.DecodeListening([]byte(f.Data))
	if err != nil {
		return feedwire.Listening{}, fmt.Errorf("DecodeListening(%s): %w", f.Data, err)
	}
	if again, err := feedwire.EncodeListening(l); err != nil || !bytes.Equal(again, []byte(f.Data)) {
		return feedwire.Listening{}, fmt.Errorf("EncodeListening of the decoded frame = %s, %v; want the frame's bytes %s", again, err, f.Data)
	}
	return l, nil
}

// next answers the stream's next frame, failing the test past five seconds
// or at the stream's end.
func (s *stream) next(t testing.TB) ssetest.Frame {
	t.Helper()
	f, err := s.read()
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// read answers the stream's next frame, or an error past five seconds or at
// the stream's end.
func (s *stream) read() (ssetest.Frame, error) {
	select {
	case f, ok := <-s.frames:
		if !ok {
			return f, errors.New("stream ended")
		}
		return f, nil
	case <-time.After(5 * time.Second):
		return ssetest.Frame{}, errors.New("no frame after 5s")
	}
}

// ended reports whether the stream ends within five seconds with no frame.
func (s *stream) ended(t testing.TB) bool {
	t.Helper()
	select {
	case f, ok := <-s.frames:
		if ok {
			t.Errorf("frame %+v, want the stream's end", f)
		}
		return !ok
	case <-time.After(5 * time.Second):
		return false
	}
}

// heads is every view hub's head offset.
func (f *Feed) heads() []uint64 {
	f.hubs.mu.Lock()
	defer f.hubs.mu.Unlock()
	heads := make([]uint64, len(f.views))
	for i, v := range f.views {
		heads[i] = v.hub.Position().Head
	}
	return heads
}
