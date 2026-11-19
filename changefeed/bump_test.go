package changefeed

import (
	"maps"
	"testing"
)

func TestBumpOneFramePerCallAndView(t *testing.T) {
	views := []viewSpec{
		{kinds: []string{"queue"}},
		{kinds: []string{"queue", "pool"}},
		{kinds: []string{"pool"}},
	}
	fx := newFixture(t, fixtureOptions{views: views})
	epoch := fx.feed.stateOf(t, 1, "live").epoch

	fx.feed.Bump("live", "queue", "pool")
	t.Run("one call naming both parts", func(t *testing.T) {
		for i, want := range []map[string]uint64{{"queue": 1}, {"queue": 1, "pool": 1}, {"pool": 1}} {
			if got := fx.feed.stateOf(t, i, "live"); got.rev != 1 || !maps.Equal(got.floors, want) {
				t.Errorf("view %d: rev %d floors %v, want 1 and %v", i, got.rev, got.floors, want)
			}
		}
	})

	for range 3 {
		fx.feed.Bump("live", "queue")
	}
	t.Run("three calls, no merge", func(t *testing.T) {
		for i, want := range []struct {
			floors map[string]uint64
			rev    uint64
		}{
			{map[string]uint64{"queue": 4}, 4},
			{map[string]uint64{"queue": 4, "pool": 1}, 4},
			{map[string]uint64{"pool": 1}, 1},
		} {
			if got := fx.feed.stateOf(t, i, "live"); got.rev != want.rev || !maps.Equal(got.floors, want.floors) {
				t.Errorf("view %d: rev %d floors %v, want %d and %v", i, got.rev, got.floors, want.rev, want.floors)
			}
		}
	})
	if got := fx.feed.stateOf(t, 1, "live"); got.epoch != epoch || len(got.revs) != 0 {
		t.Errorf("after Bumps: epoch %s map %v, want the boot epoch %s and no map", got.epoch, got.revs, epoch)
	}
}

func TestBumpOutsideSourceRefused(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	for _, c := range []struct {
		name, source string
		parts        []string
		log          []string
	}{
		{"a kind of a logged source", "live", []string{"runs"}, []string{"source=live", "part=runs"}},
		{"a logged source", "store", []string{"runs"}, []string{"source=store"}},
		{"an undeclared source", "other", []string{"queue"}, []string{"source=other"}},
		{"one part outside among parts inside", "live", []string{"queue", "nope"}, []string{"source=live", "part=nope"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			fx.feed.Bump(c.source, c.parts...)
			if n := fx.logs.count(append([]string{"level=ERROR"}, c.log...)...); n != 1 {
				t.Errorf("ERROR lines naming %v = %d, want 1; log:\n%s", c.log, n, fx.logs)
			}
			if got := fx.feed.stateOf(t, viewAdmin, "live"); got.rev != 0 || len(got.floors) != 0 {
				t.Errorf("admin view on live: rev %d floors %v, want 0 and none", got.rev, got.floors)
			}
			if got := fx.feed.stateOf(t, viewAdmin, "store"); got.rev != 0 {
				t.Errorf("admin view on store: rev %d, want 0", got.rev)
			}
		})
	}
}

func TestBumpReachesNoViewWithoutThePart(t *testing.T) {
	views := []viewSpec{
		{kinds: []string{"runs"}},
		{kinds: []string{"queue"}},
		{kinds: []string{"pool"}},
	}
	fx := newFixture(t, fixtureOptions{views: views})
	fx.feed.Bump("live", "queue")
	if got := fx.feed.stateOf(t, 1, "live"); got.rev != 1 {
		t.Errorf("queue view: rev %d, want 1", got.rev)
	}
	if got := fx.feed.stateOf(t, 2, "live"); got.rev != 0 || len(got.floors) != 0 {
		t.Errorf("pool view: rev %d floors %v, want 0 and none", got.rev, got.floors)
	}
	if got := fx.feed.stateOf(t, 0, "store"); got.rev != 0 {
		t.Errorf("runs view on store: rev %d, want 0", got.rev)
	}
	if fx.feed.views[0].at[fx.feed.byName["live"].index] != nil {
		t.Error("runs view holds a state for live, whose parts it does not hold")
	}
}
