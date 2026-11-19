package changefeed

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

// entryView is what a catch-up answers for a changed entry root.
type entryView struct {
	Entry string `json:"entry"`
	Title string `json:"title"`
}

// rootsFixture is a feed over one source whose entries kind answers each
// synthetic "entry:<key>" subject from a silent table read in the catch-up's
// transaction, beside a signal-only flags kind on "flag:".
type rootsFixture struct {
	*fixture
	live    *bolttable.Live
	entries *bolttable.Table[[]byte, row]
	// answered counts answer's calls per key; heads is the head of each
	// transaction answer ran in.
	answered map[string]int
	heads    []uint64
}

var errAnswerRefused = errors.New("answer refused")

type rootsOptions struct {
	key         func([]byte) string
	maxSubjects int
}

func newRootsFixture(t *testing.T, o rootsOptions) *rootsFixture {
	t.Helper()
	if o.key == nil {
		o.key = func(k []byte) string { return strings.ToUpper(string(k)) }
	}
	schema := bolttable.NewSchema("store")
	rf := &rootsFixture{entries: declare(t, namespace(t, schema), 0x01, "entries", true), answered: map[string]int{}}
	answer := func(tx *bolttable.ReadTx, k []byte) (entryView, bool, error) {
		rf.answered[string(k)]++
		if string(k) == "bad" {
			return entryView{}, false, errAnswerRefused
		}
		head, err := tx.Rev()
		if err != nil {
			return entryView{}, false, err
		}
		rf.heads = append(rf.heads, head)
		r, found, err := rf.entries.Get(tx, k)
		return entryView{Entry: string(k), Title: r.Name}, found, err
	}
	logs := &logBuffer{}
	feed, err := newTestFeed(engineConfig{
		sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: []Kind{
			Roots("entries", []byte("entry:"), o.key, answer),
			Signal("flags").WithSynthetic([]byte("flag:")),
		}})},
		views:       []viewSpec{{kinds: []string{"entries", "flags"}}},
		logger:      slog.New(slog.NewTextHandler(logs, nil)),
		maxSubjects: o.maxSubjects,
	})
	if err != nil {
		t.Fatal(err)
	}
	rf.fixture = &fixture{feed: feed, logs: logs}
	rf.live = rf.open(t, "store", schema, bolttable.Options{Retention: 100})
	return rf
}

func touchEntries(tx *bolttable.Tx, keys ...string) {
	for _, k := range keys {
		tx.Touch(bolttable.Synthetic([]byte("entry:" + k)))
	}
}

func TestRootsAnswerAsRows(t *testing.T) {
	rf := newRootsFixture(t, rootsOptions{})
	update(t, rf.live, func(tx *bolttable.Tx) error {
		touchEntries(tx, "a", "b")
		if err := rf.entries.Put(tx, []byte("a"), &row{Name: "alpha"}); err != nil {
			return err
		}
		return rf.entries.Put(tx, []byte("b"), &row{Name: "beta"})
	})
	update(t, rf.live, func(tx *bolttable.Tx) error {
		touchEntries(tx, "a", "b")
		tx.Touch(bolttable.Synthetic([]byte("flag:x")))
		_, err := rf.entries.Delete(tx, []byte("b"))
		return err
	})
	if st := rf.feed.stateOf(t, 0, "store"); st.rev != 2 {
		t.Errorf("view revision = %d, want 2, one per commit touching an entry", st.rev)
	}
	a := rf.catchUp(t, 0, "store", 0)
	if got := a.upserts["entries"]; len(got) != 1 || got[0] != (entryView{Entry: "a", Title: "alpha"}) {
		t.Errorf("entries upserts = %v, want only entry a, alpha", got)
	}
	if got := a.removed["entries"]; !slices.Equal(got, []string{"B"}) {
		t.Errorf("entries removed = %v, want [B], the key function's text", got)
	}
	if !slices.Equal(a.signals, []string{"flags"}) {
		t.Errorf("signals = %v, want [flags]: a root is no signal, a WithSynthetic subject is", a.signals)
	}
	if rf.answered["a"] != 1 || rf.answered["b"] != 1 {
		t.Errorf("answer calls = %v, want each root once across both commits", rf.answered)
	}
	for _, h := range rf.heads {
		if h != 2 {
			t.Errorf("heads answer read at = %v, want each 2, the catch-up's own head", rf.heads)
			break
		}
	}
}

func TestRootsCountTowardMaxSubjects(t *testing.T) {
	rf := newRootsFixture(t, rootsOptions{maxSubjects: 2})
	update(t, rf.live, func(tx *bolttable.Tx) error { touchEntries(tx, "a", "b"); return nil })
	update(t, rf.live, func(tx *bolttable.Tx) error { touchEntries(tx, "b", "a"); return nil })
	if a := rf.catchUp(t, 0, "store", 0); a.full {
		t.Fatalf("catch-up of 2 roots at a cap of 2 = full, want a partial answer")
	}
	update(t, rf.live, func(tx *bolttable.Tx) error { touchEntries(tx, "c"); return nil })
	if a := rf.catchUp(t, 0, "store", 0); !a.full || a.upserts != nil || a.removed != nil {
		t.Errorf("catch-up of 3 roots at a cap of 2 = %+v, want full and nothing else", a)
	}
}

func TestRootsAnswerErrorFailsCatchUp(t *testing.T) {
	rf := newRootsFixture(t, rootsOptions{})
	update(t, rf.live, func(tx *bolttable.Tx) error { touchEntries(tx, "ok", "bad"); return nil })
	a, err := rf.feed.catchUp(t.Context(), 0, &catchUpRequest{source: "store", epoch: rf.feed.stateOf(t, 0, "store").epoch})
	if !errors.Is(err, errAnswerRefused) {
		t.Fatalf("catch-up = %+v, %v; want the answer's error", a, err)
	}
	subject := hex.EncodeToString(bolttable.Synthetic([]byte("entry:bad")))
	if n := rf.logs.count("level=ERROR", "kind=entries", "subject="+subject); n != 1 {
		t.Errorf("ERROR lines naming the kind and subject %s = %d, want 1; log:\n%s", subject, n, rf.logs)
	}
}

// A key text the wire cannot carry as a removed key fails the catch-up, for
// a Rows kind as for a Roots kind.
func TestCatchUpRefusesKeyText(t *testing.T) {
	for _, c := range []struct{ name, text string }{{"empty", ""}, {"not UTF-8", "\xff"}} {
		key := func([]byte) string { return c.text }
		t.Run("Roots "+c.name, func(t *testing.T) {
			rf := newRootsFixture(t, rootsOptions{key: key})
			update(t, rf.live, func(tx *bolttable.Tx) error { touchEntries(tx, "gone"); return nil })
			wantKeyTextRefused(t, rf.fixture, "entries", bolttable.Synthetic([]byte("entry:gone")))
		})
		t.Run("Rows "+c.name, func(t *testing.T) {
			schema := bolttable.NewSchema("store")
			jobs := declare(t, namespace(t, schema), 0x01, "jobs", false)
			logs := &logBuffer{}
			feed, err := newTestFeed(engineConfig{
				sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: []Kind{Rows("jobs", jobs, key, viewRow)}})},
				views:   []viewSpec{{kinds: []string{"jobs"}}},
				logger:  slog.New(slog.NewTextHandler(logs, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			fx := &fixture{feed: feed, logs: logs}
			live := fx.open(t, "store", schema, bolttable.Options{Retention: 100})
			update(t, live, func(tx *bolttable.Tx) error { return jobs.Put(tx, []byte("j"), &row{Name: "j"}) })
			wantKeyTextRefused(t, fx, "jobs", jobs.Subject([]byte("j")))
		})
	}
}

func wantKeyTextRefused(t *testing.T, fx *fixture, kind string, sub bolttable.Subject) {
	t.Helper()
	a, err := fx.feed.catchUp(t.Context(), 0, &catchUpRequest{source: "store", epoch: fx.feed.stateOf(t, 0, "store").epoch})
	if err == nil || !strings.Contains(err.Error(), "key") {
		t.Fatalf("catch-up = %+v, %v; want an error naming the key text", a, err)
	}
	subject := hex.EncodeToString(sub)
	if n := fx.logs.count("level=ERROR", "kind="+kind, "subject="+subject); n != 1 {
		t.Errorf("ERROR lines naming the kind and subject %s = %d, want 1; log:\n%s", subject, n, fx.logs)
	}
}

func TestRootsRefusals(t *testing.T) {
	schema := bolttable.NewSchema("store")
	_ = namespace(t, schema)
	answer := func(*bolttable.ReadTx, []byte) (entryView, bool, error) { return entryView{}, false, nil }
	key := func(k []byte) string { return string(k) }
	start := func(kinds ...Kind) error {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: kinds})}})
		return err
	}
	t.Run("nil key function", func(t *testing.T) {
		wantRefusal(t, start(Roots[entryView]("entries", []byte("entry:"), nil, answer)), `"entries"`, "key function")
	})
	t.Run("nil answer function", func(t *testing.T) {
		wantRefusal(t, start(Roots[entryView]("entries", []byte("entry:"), key, nil)), `"entries"`, "answer function")
	})
	t.Run("prefix overlapping another kind's", func(t *testing.T) {
		err := start(Roots("entries", []byte("entry:"), key, answer), Signal("flags").WithSynthetic([]byte("entry:x")))
		wantRefusal(t, err, `"entries"`, `"flags"`, "overlapping")
	})
	t.Run("Signal of a Roots kind", func(t *testing.T) {
		rf := newRootsFixture(t, rootsOptions{})
		rf.feed.Signal("store", "entries")
		if n := rf.logs.count("level=ERROR", "kind=entries"); n != 1 {
			t.Errorf("ERROR lines for a Signal of a Roots kind = %d, want 1; log:\n%s", n, rf.logs)
		}
	})
}

type entryRows struct {
	Entries []entryView `json:"entries,omitempty"`
}

type entryRemovals struct {
	Entries []string `json:"entries,omitempty"`
}

func TestAnswerTypeMustMatchRootsKinds(t *testing.T) {
	rf := newRootsFixture(t, rootsOptions{})
	t.Run("missing field", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts struct{}      `json:"upserts"`
			Removed entryRemovals `json:"removed"`
		}](rf.feed)
		if err == nil || !strings.Contains(err.Error(), `"entries"`) {
			t.Errorf("answer type check = %v, want an error naming the entries kind", err)
		}
	})
	t.Run("matching", func(t *testing.T) {
		shape, err := newAnswerShape[struct {
			Head
			Upserts entryRows     `json:"upserts"`
			Removed entryRemovals `json:"removed"`
		}](rf.feed)
		if err != nil {
			t.Fatal(err)
		}
		got := shape.fill(&catchUpAnswer{
			upserts: map[string][]any{"entries": {entryView{Entry: "a"}}},
			removed: map[string][]string{"entries": {"B"}},
		})
		if len(got.Upserts.Entries) != 1 || got.Upserts.Entries[0].Entry != "a" || !slices.Equal(got.Removed.Entries, []string{"B"}) {
			t.Errorf("filled answer = %+v, want entry a upserted and B removed", got)
		}
	})
}
