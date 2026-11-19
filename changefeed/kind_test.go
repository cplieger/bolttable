package changefeed

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

type row struct {
	Name string `json:"name"`
}

// declare adds a table under prefix to ns, failing the test on an error.
func declare(t testing.TB, ns *bolttable.Namespace, prefix byte, name string, silent bool) *bolttable.Table[[]byte, row] {
	t.Helper()
	tb, err := bolttable.Define(ns, prefix, name, bolttable.BytesKey{}, bolttable.JSON[row](1), bolttable.TableOptions{Silent: silent})
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

func namespace(t testing.TB, s *bolttable.Schema) *bolttable.Namespace {
	t.Helper()
	ns, err := s.Namespace("app")
	if err != nil {
		t.Fatal(err)
	}
	return ns
}

func keyString(k []byte) string { return string(k) }

func viewRow(_ *bolttable.ReadTx, _ []byte, r *row) (row, error) { return *r, nil }

// wantRefusal checks err is not nil and holds every one of parts.
func wantRefusal(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("newFeed() = nil error, want one naming %q", parts)
	}
	for _, p := range parts {
		if !strings.Contains(err.Error(), p) {
			t.Errorf("newFeed() error %q does not name %q", err, p)
		}
	}
}

func TestNewRefusesNonKeySourceName(t *testing.T) {
	long := "s" + strings.Repeat("a", 32)
	for _, name := range []string{"_accounts", "2fa", "", "Store", "store-1", long} {
		t.Run(fmt.Sprintf("logged %q", name), func(t *testing.T) {
			_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: name, Schema: bolttable.NewSchema("s")})}})
			wantRefusal(t, err, fmt.Sprintf("source name %q", name))
		})
		t.Run(fmt.Sprintf("unlogged %q", name), func(t *testing.T) {
			_, err := newTestFeed(engineConfig{sources: []sourceSpec{unlogged(name, "queue")}})
			wantRefusal(t, err, fmt.Sprintf("source name %q", name))
		})
	}
	t.Run("key names start", func(t *testing.T) {
		names := []string{"store", "a", "live_2", "s" + strings.Repeat("a", 31)}
		var sources []sourceSpec
		for i, n := range names {
			sources = append(sources, unlogged(n, fmt.Sprintf("part%d", i)))
		}
		f, err := newTestFeed(engineConfig{sources: sources})
		if err != nil || f == nil {
			t.Errorf("newFeed() = %v, %v, want a feed and nil", f, err)
		}
	})
	t.Run("duplicate source", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{unlogged("live", "a"), unlogged("live", "b")}})
		wantRefusal(t, err, `source "live" declared twice`)
	})
	t.Run("logged source without schema", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store"})}})
		wantRefusal(t, err, `source "store" has no schema`)
	})
}

func TestNewRefusesKindConflicts(t *testing.T) {
	t.Run("two kinds on one prefix", func(t *testing.T) {
		s := bolttable.NewSchema("s")
		runs := declare(t, namespace(t, s), 0x01, "runs", false)
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: s, Kinds: []Kind{
			Rows("runs", runs, keyString, viewRow),
			Signal("budgets", runs),
		}})}})
		wantRefusal(t, err, `kinds "runs" and "budgets"`, "prefix 0x01")
	})
	t.Run("one mark", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{
			Signal("history").WithMarks("history"),
			Signal("config").WithMarks("config", "history"),
		}})}})
		wantRefusal(t, err, `kinds "history" and "config"`, `mark "history"`)
	})
	t.Run("one mark in two sources", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{
			logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{Signal("store_reset").WithMarks("reset")}}),
			logged(Source{Name: "settings", Schema: bolttable.NewSchema("t"), Kinds: []Kind{Signal("settings").WithMarks("reset")}}),
		}})
		if err != nil {
			t.Errorf("newFeed() = %v, want nil", err)
		}
	})
	t.Run("overlapping synthetic prefixes", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{
			Signal("roots").WithSynthetic([]byte("root/")),
			Signal("movies").WithSynthetic([]byte("root/movie")),
		}})}})
		wantRefusal(t, err, `kinds "roots" and "movies"`, "synthetic prefixes")
	})
	t.Run("disjoint synthetic prefixes", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{
			Signal("movies").WithSynthetic([]byte("movie/")),
			Signal("shows").WithSynthetic([]byte("show/")),
		}})}})
		if err != nil {
			t.Errorf("newFeed() = %v, want nil", err)
		}
	})
	t.Run("sixty-five kinds", func(t *testing.T) {
		var kinds []Kind
		for i := range 40 {
			kinds = append(kinds, Signal(fmt.Sprintf("k%d", i)).WithMarks(fmt.Sprintf("m%d", i)))
		}
		var parts []string
		for i := range 25 {
			parts = append(parts, fmt.Sprintf("p%d", i))
		}
		sources := []sourceSpec{logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: kinds}), unlogged("live", parts...)}
		_, err := newTestFeed(engineConfig{sources: sources})
		wantRefusal(t, err, "65 kinds")
		sources[1] = unlogged("live", parts[:24]...)
		if _, err := newTestFeed(engineConfig{sources: sources}); err != nil {
			t.Errorf("newFeed() with 64 kinds = %v, want nil", err)
		}
	})
	t.Run("bad kind names", func(t *testing.T) {
		long := strings.Repeat("k", 33)
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{
			logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{
				Signal("Runs").WithMarks("a"), Signal("").WithMarks("b"), Signal(long).WithMarks("c"),
			}}),
			unlogged("live", "queue-depth"),
		}})
		wantRefusal(t, err, `kind name "Runs"`, `kind name ""`, fmt.Sprintf("kind name %q", long), `kind name "queue-depth"`)
	})
	t.Run("one kind in two sources", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{
			logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{Signal("status").WithMarks("a")}}),
			unlogged("live", "status"),
		}})
		wantRefusal(t, err, `kind "status" declared twice`)
	})
	t.Run("kind claiming no recorded table", func(t *testing.T) {
		s := bolttable.NewSchema("s")
		ns := namespace(t, s)
		activity := declare(t, ns, 0x02, "activity", true)
		other := declare(t, namespace(t, bolttable.NewSchema("t")), 0x07, "other", false)
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: s, Kinds: []Kind{
			Signal("activity", activity), Signal("other", other),
		}})}})
		wantRefusal(t, err, `kind "activity" claims prefix 0x02`, `kind "other" claims prefix 0x07`)
	})
	t.Run("constructor faults", func(t *testing.T) {
		var nilTable *bolttable.Table[[]byte, row]
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{
			Rows("runs", nilTable, keyString, viewRow), Signal("budgets", nilTable),
		}})}})
		wantRefusal(t, err, `kind "runs": Rows needs a table`, `kind "budgets": table 0 of Signal is nil`)
	})
	t.Run("every refusal joined", func(t *testing.T) {
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{
			unlogged("_live", "Queue"),
			logged(Source{Name: "store", Schema: bolttable.NewSchema("s"), Kinds: []Kind{
				Signal("a").WithMarks("m"), Signal("b").WithMarks("m"),
			}}),
		}})
		wantRefusal(t, err, `source name "_live"`, `kind name "Queue"`, `mark "m"`)
	})
}

func TestKindBuildersCopy(t *testing.T) {
	base := Signal("roots").WithMarks("history").WithSynthetic([]byte("root/"))
	movies := base.WithMarks("config").WithSynthetic([]byte("movie/"))
	_ = base.WithMarks("accounts").WithSynthetic([]byte("show/"))
	if got := base.claims(); !slices.Equal(got.marks, []string{"history"}) || len(got.synthetic) != 1 {
		t.Errorf("base kind claims marks %q and %d synthetic prefixes after deriving, want [history] and 1", got.marks, len(got.synthetic))
	}
	if got := movies.claims(); !slices.Equal(got.marks, []string{"history", "config"}) || len(got.synthetic) != 2 || string(got.synthetic[1]) != "movie/" {
		t.Errorf("derived kind claims marks %q and synthetic %q, want [history config] and [root/ movie/]", got.marks, got.synthetic)
	}
	prefix := []byte("show/")
	shows := Signal("shows").WithSynthetic(prefix)
	prefix[0] = 'x'
	if got := string(shows.claims().synthetic[0]); got != "show/" {
		t.Errorf("WithSynthetic kept the caller's slice: prefix now %q", got)
	}
}

func TestNewRefusesUnclaimedTable(t *testing.T) {
	build := func(t *testing.T, claimBudgets bool) error {
		t.Helper()
		s := bolttable.NewSchema("s")
		ns := namespace(t, s)
		runs := declare(t, ns, 0x01, "runs", false)
		budgets := declare(t, ns, 0x03, "budgets", false)
		declare(t, ns, 0x02, "activity", true)
		kinds := []Kind{Rows("runs", runs, keyString, viewRow)}
		if claimBudgets {
			kinds = append(kinds, Signal("budgets", budgets))
		}
		_, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: s, Kinds: kinds})}})
		return err
	}
	t.Run("unclaimed table refused", func(t *testing.T) {
		err := build(t, false)
		wantRefusal(t, err, `table prefix 0x03 of source "store" has no kind`)
		if err != nil && strings.Contains(err.Error(), "0x02") {
			t.Errorf("newFeed() error %q names the silent table 0x02", err)
		}
	})
	t.Run("every table claimed", func(t *testing.T) {
		if err := build(t, true); err != nil {
			t.Errorf("newFeed() = %v, want nil", err)
		}
	})
}
