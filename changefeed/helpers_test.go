package changefeed

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// Views of the fixture feed: read holds the rows of the store, admin every
// kind of every source.
const (
	viewRead = iota
	viewAdmin
)

var fixtureViews = []viewSpec{
	{kinds: []string{"runs", "messages", "threads"}},
	{kinds: []string{"runs", "budgets", "messages", "threads", "alerts", "settings", "queue", "pool"}},
}

// fixture is a feed over two logged sources, store and settings, each on its
// own Live, and one unlogged source, live. The store has a Rows kind (runs,
// which also claims the mark rerun), a Signal kind (budgets), a silent
// activity table, a child table (messages) whose BeforeCommit names a
// synthetic parent claimed by threads, and a mark-only kind (alerts).
type fixture struct {
	feed     *Feed
	logs     *logBuffer
	store    *bolttable.Live
	settings *bolttable.Live

	runs, budgets, activity, messages *bolttable.Table[[]byte, row]
	prefs                             *bolttable.Table[[]byte, row]
}

type fixtureOptions struct {
	views             []viewSpec
	storeRetention    int
	settingsRetention int
	maxSubjects       int
	maxAnswer         int
}

func newFixture(t testing.TB, o fixtureOptions) *fixture {
	t.Helper()
	if o.views == nil {
		o.views = fixtureViews
	}
	fx := &fixture{logs: &logBuffer{}}
	storeSchema := bolttable.NewSchema("store")
	ns := namespace(t, storeSchema)
	fx.runs = declare(t, ns, 0x01, "runs", false)
	fx.budgets = declare(t, ns, 0x02, "budgets", false)
	fx.activity = declare(t, ns, 0x03, "activity", true)
	fx.messages = declare(t, ns, 0x04, "messages", false)
	settingsSchema := bolttable.NewSchema("settings")
	fx.prefs = declare(t, namespace(t, settingsSchema), 0x01, "settings", false)

	feed, err := newFeed(engineConfig{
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
	fx.settings = fx.open(t, "settings", settingsSchema, bolttable.Options{Retention: o.settingsRetention})
	t.Cleanup(func() { shutdown(t, fx.feed) })
	return fx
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
