package changefeed

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2/feedwire"
)

func TestCommitMovesOnlyViewsHoldingItsKinds(t *testing.T) {
	views := []viewSpec{
		{kinds: []string{"runs"}},
		{kinds: []string{"budgets"}},
		{kinds: []string{"runs", "budgets"}},
	}
	fx := newFixture(t, fixtureOptions{views: views, storeRetention: 100})
	before := storeHead(t, fx.store)

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	t.Run("runs commit", func(t *testing.T) {
		if got := fx.feed.stateOf(t, 0, "store"); got.rev != 1 || !maps.Equal(got.floors, map[string]uint64{"runs": 1}) {
			t.Errorf("runs view: rev %d floors %v, want 1 and runs:1", got.rev, got.floors)
		}
		if got := fx.feed.stateOf(t, 1, "store"); got.rev != 0 || len(got.floors) != 0 {
			t.Errorf("budgets view: rev %d floors %v, want 0 and none", got.rev, got.floors)
		}
		if got := fx.feed.stateOf(t, 2, "store"); got.rev != 1 || !maps.Equal(got.floors, map[string]uint64{"runs": 1}) {
			t.Errorf("both view: rev %d floors %v, want 1 and runs:1", got.rev, got.floors)
		}
	})

	update(t, fx.store, func(tx *bolttable.Tx) error {
		if err := put(tx, fx.runs, "r2"); err != nil {
			return err
		}
		return put(tx, fx.budgets, "b1")
	})
	t.Run("one commit of both kinds steps each view once", func(t *testing.T) {
		if got := fx.feed.stateOf(t, 0, "store"); got.rev != 2 || !maps.Equal(got.floors, map[string]uint64{"runs": 2}) {
			t.Errorf("runs view: rev %d floors %v, want 2 and runs:2", got.rev, got.floors)
		}
		if got := fx.feed.stateOf(t, 1, "store"); got.rev != 1 || !maps.Equal(got.floors, map[string]uint64{"budgets": 1}) {
			t.Errorf("budgets view: rev %d floors %v, want 1 and budgets:1", got.rev, got.floors)
		}
		if got := fx.feed.stateOf(t, 2, "store"); got.rev != 2 || !maps.Equal(got.floors, map[string]uint64{"runs": 2, "budgets": 2}) {
			t.Errorf("both view: rev %d floors %v, want 2 and runs:2 budgets:2", got.rev, got.floors)
		}
	})

	update(t, fx.store, func(tx *bolttable.Tx) error { tx.Mark("alert"); return nil })
	t.Run("a commit naming no kind of a view leaves it", func(t *testing.T) {
		for i, want := range []uint64{2, 1, 2} {
			if got := fx.feed.stateOf(t, i, "store"); got.rev != want {
				t.Errorf("view %d: rev %d, want %d", i, got.rev, want)
			}
		}
	})

	t.Run("each view revision maps to its commit's store revision", func(t *testing.T) {
		got := fx.feed.stateOf(t, 2, "store")
		want := []uint64{before, before + 1, before + 2}
		if got.first != 0 || !slices.Equal(got.revs, want) {
			t.Errorf("both view map from %d = %v, want from 0 %v", got.first, got.revs, want)
		}
		if got := fx.feed.stateOf(t, 1, "store"); !slices.Equal(got.revs, []uint64{before, before + 2}) {
			t.Errorf("budgets view map = %v, want %v", got.revs, []uint64{before, before + 2})
		}
	})
}

func TestOpenMapsRevisionZeroToHead(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1", "r2") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r3") })
	if err := fx.store.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	head := storeHead(t, fx.store)
	got := fx.feed.stateOf(t, viewRead, "store")
	if got.rev != 0 || got.first != 0 || !slices.Equal(got.revs, []uint64{head}) || len(got.floors) != 0 {
		t.Errorf("after reopen: rev %d, map from %d %v, floors %v; want rev 0, map from 0 [%d], no floor", got.rev, got.first, got.revs, got.floors, head)
	}
}

func TestUnchangedPutMakesNoRevision(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	admin := fx.connect(t, viewAdmin, "")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	before := fx.feed.stateOf(t, viewAdmin, "store")
	head := storeHead(t, fx.store)

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })

	if got := storeHead(t, fx.store); got != head {
		t.Errorf("store head after an unchanged put = %d, want %d", got, head)
	}
	if got := fx.feed.stateOf(t, viewAdmin, "store"); got.rev != before.rev || !slices.Equal(got.revs, before.revs) {
		t.Errorf("view after an unchanged put: rev %d map %v, want rev %d map %v", got.rev, got.revs, before.rev, before.revs)
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return fx.runs.Put(tx, []byte("r1"), &row{Name: "changed"}) })
	if got := fx.feed.stateOf(t, viewAdmin, "store"); got.rev != before.rev+1 {
		t.Errorf("view after a changed put: rev %d, want %d", got.rev, before.rev+1)
	}
	for _, rev := range []uint64{1, 2} {
		wantChanged(t, admin, feedwire.Changed{Source: "store", Epoch: before.epoch, Rev: rev, Kinds: []string{"runs"}})
	}
}

func TestSilentActivityWriteMakesNoFrame(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	admin := fx.connect(t, viewAdmin, "")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.activity, "session1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.activity, "session1", "key1") })
	for _, v := range []int{viewRead, viewAdmin} {
		if got := fx.feed.stateOf(t, v, "store"); got.rev != 0 || len(got.floors) != 0 {
			t.Errorf("view %d after activity writes: rev %d floors %v, want 0 and none", v, got.rev, got.floors)
		}
	}
	update(t, fx.store, func(tx *bolttable.Tx) error {
		if err := put(tx, fx.activity, "session2"); err != nil {
			return err
		}
		return put(tx, fx.runs, "r1")
	})
	if got := fx.feed.stateOf(t, viewAdmin, "store"); got.rev != 1 || !maps.Equal(got.floors, map[string]uint64{"runs": 1}) {
		t.Errorf("after an activity write beside a run: rev %d floors %v, want 1 and runs:1", got.rev, got.floors)
	}
	wantChanged(t, admin, feedwire.Changed{Source: "store", Epoch: fx.feed.stateOf(t, viewAdmin, "store").epoch, Rev: 1, Kinds: []string{"runs"}})
}

func TestSwapGivesOnlyThatSourceANewEpoch(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100, settingsRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	update(t, fx.settings, func(tx *bolttable.Tx) error { return put(tx, fx.prefs, "theme") })
	store := fx.feed.stateOf(t, viewAdmin, "store")
	settings := fx.feed.stateOf(t, viewAdmin, "settings")
	if settings.rev != 1 || settings.floors["settings"] != 1 {
		t.Fatalf("settings before the swap: rev %d floors %v, want 1 and settings:1", settings.rev, settings.floors)
	}

	if err := fx.settings.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}

	got := fx.feed.stateOf(t, viewAdmin, "settings")
	if got.epoch == settings.epoch || !feedwire.ValidEpoch(got.epoch) {
		t.Errorf("settings epoch after the swap = %q, want a new one (was %q)", got.epoch, settings.epoch)
	}
	if got.rev != 0 || len(got.floors) != 0 {
		t.Errorf("settings after the swap: rev %d floors %v, want 0 and none", got.rev, got.floors)
	}
	after := fx.feed.stateOf(t, viewAdmin, "store")
	if after.epoch != store.epoch || after.rev != store.rev || !maps.Equal(after.floors, store.floors) || !slices.Equal(after.revs, store.revs) {
		t.Errorf("store after the settings swap = %+v, want unchanged %+v", after, store)
	}
}

func TestWireEpochDiffersPerView(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	read := fx.feed.stateOf(t, viewRead, "store")
	admin := fx.feed.stateOf(t, viewAdmin, "store")
	for name, e := range map[string]string{"read": read.epoch, "admin": admin.epoch} {
		if !feedwire.ValidEpoch(e) {
			t.Errorf("%s view epoch %q is not 32 lowercase hex", name, e)
		}
	}
	if read.epoch == admin.epoch {
		t.Errorf("read and admin views share epoch %q", read.epoch)
	}
	db := fx.store.Epoch()
	if strings.Contains(read.epoch, hex.EncodeToString(db[:])) || strings.Contains(admin.epoch, hex.EncodeToString(db[:])) {
		t.Errorf("a view epoch carries the DB epoch %x", db)
	}

	t.Run("another feed over the same open gives other epochs", func(t *testing.T) {
		other := newFixture(t, fixtureOptions{storeRetention: 100})
		if got := other.feed.stateOf(t, viewRead, "store").epoch; got == read.epoch {
			t.Errorf("two feeds share epoch %q", got)
		}
	})
	t.Run("an unlogged source has an epoch per view", func(t *testing.T) {
		live := fx.feed.stateOf(t, viewAdmin, "live")
		if !feedwire.ValidEpoch(live.epoch) || live.epoch == admin.epoch {
			t.Errorf("live epoch = %q, want 32 lowercase hex unlike the store's %q", live.epoch, admin.epoch)
		}
	})
}

func TestRetentionZeroWarnsOnce(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 0, settingsRetention: 10})
	if err := fx.store.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if n := fx.logs.count("level=WARN", "source=store", "Retention"); n != 1 {
		t.Errorf("store WARN lines naming Retention = %d, want 1; log:\n%s", n, fx.logs)
	}
	if n := fx.logs.count("level=WARN", "source=settings"); n != 0 {
		t.Errorf("settings WARN lines = %d, want 0; log:\n%s", n, fx.logs)
	}
}

// Since answers from store revision s while s >= head - Retention
// (bolttable's ReadTx.Since): the map keeps exactly those entries.
func TestMapTrimmedWithLog(t *testing.T) {
	const retention = 5
	fx := newFixture(t, fixtureOptions{views: []viewSpec{{kinds: []string{"runs"}}}, storeRetention: retention})
	for i := range 3 * retention {
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, fmt.Sprint("a", i)) })
		// A commit no kind of the view names moves the store head alone.
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.budgets, fmt.Sprint("a", i)) })
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "last") })

	t.Run("sparse", func(t *testing.T) {
		head := storeHead(t, fx.store)
		got := fx.feed.stateOf(t, 0, "store")
		// The view's commits are every other store revision up to head.
		want := []uint64{head - 4, head - 2, head}
		if !slices.Equal(got.revs, want) || got.first+uint64(len(got.revs))-1 != got.rev {
			t.Errorf("map from %d = %v (view at %d), want %v ending at the view's revision", got.first, got.revs, got.rev, want)
		}
	})

	for i := range retention + 1 {
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, fmt.Sprint("b", i)) })
	}
	t.Run("dense", func(t *testing.T) {
		head := storeHead(t, fx.store)
		got := fx.feed.stateOf(t, 0, "store")
		var want []uint64
		for s := head - retention; s <= head; s++ {
			want = append(want, s)
		}
		if !slices.Equal(got.revs, want) || got.first+uint64(len(got.revs))-1 != got.rev {
			t.Errorf("map from %d = %v (view at %d), want %v ending at the view's revision", got.first, got.revs, got.rev, want)
		}
		err := fx.store.View(t.Context(), func(r *bolttable.ReadTx) error {
			for _, s := range []uint64{want[0] - 1, want[0]} {
				p, err := r.Since(s, 1)
				if err != nil {
					return err
				}
				if p.Full != (s < want[0]) {
					t.Errorf("Since(%d).Full = %v: the map's lowest entry %d is not the log's lowest answerable revision", s, p.Full, want[0])
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestViewRevisionBound(t *testing.T) {
	fx := newFixture(t, fixtureOptions{views: []viewSpec{{kinds: []string{"runs"}}}, storeRetention: 100})
	v, s := fx.feed.views[0], fx.feed.byName["store"]
	v.mu.Lock()
	v.at[s.index].rev = feedwire.MaxRev - 1
	v.mu.Unlock()

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	t.Run("MaxRev served", func(t *testing.T) {
		h, err := v.head(s.index)
		if err != nil || h.rev != feedwire.MaxRev || h.epoch != fx.feed.stateOf(t, 0, "store").epoch {
			t.Errorf("head() = %+v, %v, want %d on the view's epoch and nil", h, err, uint64(feedwire.MaxRev))
		}
	})

	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r2") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r3") })
	t.Run("past MaxRev never served", func(t *testing.T) {
		h, err := v.head(s.index)
		if !errors.Is(err, errRevBound) {
			t.Errorf("head() = %+v, %v, want errRevBound", h, err)
		}
		if got := fx.feed.stateOf(t, 0, "store"); got.rev > feedwire.MaxRev || got.floors["runs"] > feedwire.MaxRev {
			t.Errorf("state past MaxRev: rev %d floors %v", got.rev, got.floors)
		}
	})
	t.Run("logged once", func(t *testing.T) {
		if n := fx.logs.count("level=ERROR", "source=store"); n != 1 {
			t.Errorf("ERROR lines = %d, want 1; log:\n%s", n, fx.logs)
		}
	})
	t.Run("a new epoch serves again", func(t *testing.T) {
		if err := fx.store.Swap(t.Context(), func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r4") })
		if h, err := v.head(s.index); err != nil || h.rev != 1 {
			t.Errorf("head() after the reopen = %+v, %v, want revision 1 and nil", h, err)
		}
	})
}

func TestCommitBeforeOpenUnannounced(t *testing.T) {
	f, s, runs := newFixtureFeed(t)
	db, err := bolttable.Open(filepath.Join(t.TempDir(), "s.bolt"), s, bolttable.Options{Retention: 10, OnCommit: f.OnCommit("store")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return put(tx, runs, "r1") }); err != nil {
		t.Fatal(err)
	}
	v := f.views[0]
	v.mu.Lock()
	vs := v.at[f.byName["store"].index]
	rev, epoch := vs.rev, vs.epoch
	v.mu.Unlock()
	if rev != 0 || epoch != "" {
		t.Errorf("a source never opened: rev %d epoch %q after a commit, want 0 and none", rev, epoch)
	}
}

// newFixtureFeed builds a feed of one logged source, store, with one Rows
// kind, runs, on its schema, and one view holding it; nothing is started.
func newFixtureFeed(t *testing.T) (*Feed, *bolttable.Schema, *bolttable.Table[[]byte, row]) {
	t.Helper()
	s := bolttable.NewSchema("store")
	runs := declare(t, namespace(t, s), 0x01, "runs", false)
	f, err := newTestFeed(engineConfig{
		sources: []sourceSpec{logged(Source{Name: "store", Schema: s, Kinds: []Kind{Rows("runs", runs, keyString, viewRow)}})},
		views:   []viewSpec{{kinds: []string{"runs"}}},
		logger:  slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdown(t, f) })
	return f, s, runs
}

func TestStartRefusals(t *testing.T) {
	newLive := func(t *testing.T, f *Feed) *bolttable.Live {
		t.Helper()
		_, s, _ := newFixtureFeed(t)
		l, err := bolttable.NewLive(filepath.Join(t.TempDir(), "s.bolt"), s, bolttable.Options{OnCommit: f.OnCommit("store")})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		return l
	}
	t.Run("undeclared source", func(t *testing.T) {
		f, _, _ := newFixtureFeed(t)
		if err := f.Start("other", newLive(t, f)); err == nil || !strings.Contains(err.Error(), `"other"`) {
			t.Errorf("Start(other) = %v, want an error naming it", err)
		}
	})
	t.Run("nil live", func(t *testing.T) {
		f, _, _ := newFixtureFeed(t)
		_ = f.OnCommit("store")
		if err := f.Start("store", nil); err == nil {
			t.Error("Start(store, nil) = nil, want an error")
		}
	})
	t.Run("twice", func(t *testing.T) {
		f, _, _ := newFixtureFeed(t)
		l := newLive(t, f)
		if err := f.Start("store", l); err != nil {
			t.Fatal(err)
		}
		if err := f.Start("store", l); err == nil || !strings.Contains(err.Error(), "twice") {
			t.Errorf("second Start = %v, want an error naming twice", err)
		}
	})
	t.Run("OnCommit never asked", func(t *testing.T) {
		f, _, _ := newFixtureFeed(t)
		other, _, _ := newFixtureFeed(t)
		l := newLive(t, other)
		if err := f.Start("store", l); err == nil || !strings.Contains(err.Error(), "OnCommit") {
			t.Errorf("Start without OnCommit = %v, want an error naming OnCommit", err)
		}
	})
	t.Run("unlogged source", func(t *testing.T) {
		fx := newFixture(t, fixtureOptions{})
		if err := fx.feed.Start("live", fx.store); err == nil || !strings.Contains(err.Error(), "unlogged") {
			t.Errorf("Start(live) = %v, want an error naming unlogged", err)
		}
	})
}

func TestOnCommitOutsideLoggedSourceLogged(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	for _, name := range []string{"other", "live"} {
		fn := fx.feed.OnCommit(name)
		fn(bolttable.Change{Rev: 1, Marks: []string{"alert"}})
		if n := fx.logs.count("level=ERROR", "source="+name); n != 1 {
			t.Errorf("ERROR lines for OnCommit(%q) = %d, want 1; log:\n%s", name, n, fx.logs)
		}
	}
}

func TestNewRefusesViewOfUndeclaredKind(t *testing.T) {
	_, err := newTestFeed(engineConfig{
		sources: []sourceSpec{unlogged("live", "queue")},
		views:   []viewSpec{{kinds: []string{"queue", "pool"}}},
	})
	wantRefusal(t, err, `"pool"`)
}
