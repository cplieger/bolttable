package changefeed

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
)

// propReplay is the replay of every hub in the views property, small enough
// that a fresh hello's floor moves with the view's own frame count.
const propReplay = 8

// fixtureSources lists the fixture feed's sources in declaration order,
// each with its kinds; logged reports a source with a store.
var fixtureSources = []struct {
	name   string
	kinds  []string
	logged bool
}{
	{"store", []string{"runs", "budgets", "messages", "threads", "alerts"}, true},
	{"settings", []string{"settings"}, true},
	{"live", []string{"queue", "pool"}, false},
}

// propCommit is one commit of a logged source that touched a kind: its
// kinds, per Rows kind the keys whose row subject it names, and the kinds
// it touched through a mark, a synthetic subject or a Signal kind's table.
type propCommit struct {
	kinds   map[string]bool
	signals map[string]bool
	rows    map[string][]string
}

// propFrame is one frame a view's stream should receive after it connected:
// a changed frame, or an app event with its data.
type propFrame struct {
	changed feedwire.Changed
	event   string
	data    string
}

// propView is what the design says one view hears, computed from the
// operations touching its own kinds and events alone.
type propView struct {
	kinds  map[string]bool
	events map[string]bool
	rev    map[string]uint64
	floors map[string]map[string]uint64
	// at maps each view revision of a logged source to the index in the
	// model's commits of the commit that made it; revision 0 is the open.
	at     map[string][]int
	frames []propFrame
}

// propModel is the expected state of the fixture under random operations.
type propModel struct {
	tables  map[string]map[string]string // table name to key to the row's name
	commits map[string][]propCommit
	views   []*propView
}

func newPropModel(specs []viewSpec) *propModel {
	m := &propModel{tables: map[string]map[string]string{}, commits: map[string][]propCommit{}}
	for _, vs := range specs {
		v := &propView{kinds: setOf(vs.kinds), events: setOf(vs.events), rev: map[string]uint64{}, floors: map[string]map[string]uint64{}, at: map[string][]int{}}
		for _, s := range fixtureSources {
			v.floors[s.name] = map[string]uint64{}
			v.at[s.name] = []int{-1}
		}
		m.views = append(m.views, v)
	}
	for _, tb := range []string{"runs", "budgets", "activity", "messages", "prefs"} {
		m.tables[tb] = map[string]string{}
	}
	return m
}

func setOf(names []string) map[string]bool {
	s := map[string]bool{}
	for _, n := range names {
		s[n] = true
	}
	return s
}

// announce applies a commit or Bump of source touching kinds to every view
// holding one of them: one revision step and one frame naming the kinds it
// holds.
func (m *propModel) announce(source string, logged bool, kinds map[string]bool) {
	for _, v := range m.views {
		var held []string
		for k := range kinds {
			if v.kinds[k] {
				held = append(held, k)
			}
		}
		if len(held) == 0 {
			continue
		}
		slices.Sort(held)
		v.rev[source]++
		for _, k := range held {
			v.floors[source][k] = v.rev[source]
		}
		if logged {
			v.at[source] = append(v.at[source], len(m.commits[source])-1)
		}
		v.frames = append(v.frames, propFrame{changed: feedwire.Changed{Source: source, Rev: v.rev[source], Kinds: held}})
	}
}

// propTx is one transaction being built: the fixture's writes and the
// model's view of what they touch.
type propTx struct {
	m      *propModel
	writes []func(*bolttable.Tx) error
	commit propCommit
}

func (p *propTx) touch(kind string) {
	p.commit.kinds[kind] = true
	p.commit.signals[kind] = true
}

func (p *propTx) touchRow(kind, key string) {
	p.commit.kinds[kind] = true
	if !slices.Contains(p.commit.rows[kind], key) {
		p.commit.rows[kind] = append(p.commit.rows[kind], key)
	}
}

// put writes name under key in tb, touching kind unless the row already
// holds that name, as bolttable records no unchanged put.
func (p *propTx) put(tb *bolttable.Table[[]byte, row], table, key, name string, touched func()) {
	p.writes = append(p.writes, func(tx *bolttable.Tx) error { return tb.Put(tx, []byte(key), &row{Name: name}) })
	if old, ok := p.m.tables[table][key]; ok && old == name {
		return
	}
	p.m.tables[table][key] = name
	if touched != nil {
		touched()
	}
}

// del deletes key from tb, touching kind when the row exists.
func (p *propTx) del(tb *bolttable.Table[[]byte, row], table, key string, touched func()) {
	p.writes = append(p.writes, func(tx *bolttable.Tx) error { _, err := tb.Delete(tx, []byte(key)); return err })
	if _, ok := p.m.tables[table][key]; !ok {
		return
	}
	delete(p.m.tables[table], key)
	touched()
}

// storeWrite adds one random store write to p.
func (fx *fixture) storeWrite(r *rand.Rand, p *propTx) {
	key := fmt.Sprintf("k%d", r.IntN(3))
	name := fmt.Sprintf("%s=%d", key, r.IntN(3))
	thread := fmt.Sprintf("t%d", r.IntN(2))
	msg := fmt.Sprintf("%s/m%d", thread, r.IntN(2))
	msgName := fmt.Sprintf("%s=%d", msg, r.IntN(3))
	parent := func() { p.touchRow("messages", msg); p.touch("threads") }
	switch r.IntN(9) {
	case 0:
		p.put(fx.runs, "runs", key, name, func() { p.touchRow("runs", key) })
	case 1:
		p.del(fx.runs, "runs", key, func() { p.touchRow("runs", key) })
	case 2:
		p.put(fx.budgets, "budgets", key, name, func() { p.touch("budgets") })
	case 3:
		p.put(fx.activity, "activity", key, name, nil)
	case 4:
		p.put(fx.messages, "messages", msg, msgName, parent)
	case 5:
		p.del(fx.messages, "messages", msg, parent)
	case 6:
		p.writes = append(p.writes, func(tx *bolttable.Tx) error { tx.Touch(threadSubject(thread)); return nil })
		p.touch("threads")
	case 7:
		p.writes = append(p.writes, func(tx *bolttable.Tx) error { tx.Mark("alert"); return nil })
		p.touch("alerts")
	case 8:
		p.writes = append(p.writes, func(tx *bolttable.Tx) error { tx.Mark("rerun"); return nil })
		p.touch("runs")
	}
}

// commitTx commits p on source's live and applies it to the model.
func (fx *fixture) commitTx(t *testing.T, m *propModel, source string, live *bolttable.Live, p *propTx) {
	t.Helper()
	update(t, live, func(tx *bolttable.Tx) error {
		for _, w := range p.writes {
			if err := w(tx); err != nil {
				return err
			}
		}
		return nil
	})
	if len(p.commit.kinds) == 0 {
		return
	}
	m.commits[source] = append(m.commits[source], p.commit)
	m.announce(source, true, p.commit.kinds)
}

func (m *propModel) newTx() *propTx {
	return &propTx{m: m, commit: propCommit{kinds: map[string]bool{}, signals: map[string]bool{}, rows: map[string][]string{}}}
}

// step runs one random operation on the fixture and the model.
func (fx *fixture) step(t *testing.T, r *rand.Rand, m *propModel, i int) {
	t.Helper()
	switch n := r.IntN(20); {
	case n < 10:
		p := m.newTx()
		for range 1 + r.IntN(3) {
			fx.storeWrite(r, p)
		}
		fx.commitTx(t, m, "store", fx.store, p)
	case n < 13:
		p := m.newTx()
		key := fmt.Sprintf("p%d", r.IntN(2))
		p.put(fx.prefs, "prefs", key, fmt.Sprintf("%s=%d", key, r.IntN(3)), func() { p.touch("settings") })
		fx.commitTx(t, m, "settings", fx.settings, p)
	case n < 16:
		parts := [][]string{{"queue"}, {"pool"}, {"queue", "pool"}}[r.IntN(3)]
		fx.feed.Bump("live", parts...)
		m.announce("live", false, setOf(parts))
	case n < 17:
		head := storeHead(t, fx.store)
		fx.feed.Signal("store", "alerts")
		eventually(t, "the Signal's commit", func() bool { return storeHead(t, fx.store) > head })
		// The head is read before OnCommit returns; a commit starts only
		// after the one before it has announced.
		update(t, fx.store, func(*bolttable.Tx) error { return nil })
		m.commits["store"] = append(m.commits["store"], propCommit{kinds: setOf([]string{"alerts"}), signals: setOf([]string{"alerts"})})
		m.announce("store", true, setOf([]string{"alerts"}))
	default:
		name := fixtureEvents[r.IntN(len(fixtureEvents))]
		data := fmt.Sprintf(`{"op":%d}`, i)
		if err := fx.feed.Publish(name, []byte(data)); err != nil {
			t.Fatal(err)
		}
		for _, v := range m.views {
			if v.events[name] {
				v.frames = append(v.frames, propFrame{event: name, data: data})
			}
		}
	}
}

// randomViews builds two to four views, each with a random non-empty kind
// set and a random set of the fixture's app events.
func randomViews(r *rand.Rand) []viewSpec {
	var all []string
	for _, s := range fixtureSources {
		all = append(all, s.kinds...)
	}
	specs := make([]viewSpec, 2+r.IntN(3))
	for i := range specs {
		for len(specs[i].kinds) == 0 {
			for _, k := range all {
				if r.IntN(2) == 0 {
					specs[i].kinds = append(specs[i].kinds, k)
				}
			}
		}
		for _, e := range fixtureEvents {
			if r.IntN(2) == 0 {
				specs[i].events = append(specs[i].events, e)
			}
		}
	}
	return specs
}

// opens is how many listening frames the opens put on v's hub before any
// test operation: one per logged source it holds a kind of.
func (v *propView) opens() uint64 {
	var n uint64
	for _, s := range fixtureSources {
		if s.logged && v.holdsAny(s.kinds) {
			n++
		}
	}
	return n
}

func (v *propView) holdsAny(kinds []string) bool {
	return slices.ContainsFunc(kinds, func(k string) bool { return v.kinds[k] })
}

// TestViewsLeakNothing runs random commits, Signals, Bumps and app events
// over random views and checks each view against a model computed from its
// own kinds and events alone: its frames, raw ids, hello and listening
// frame, revisions, floors and catch-ups. Since the model of one view never
// reads another view's operations, no view's numbers count another's.
func TestViewsLeakNothing(t *testing.T) {
	const seeds, steps = 24, 40
	for seed := range uint64(seeds) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
			specs := randomViews(r)
			fx := newFixture(t, fixtureOptions{
				views: specs, storeRetention: 1000, settingsRetention: 1000,
				hubOptions: []sse.Option{sse.WithReplay(propReplay), sse.WithReplayTTL(2 * time.Minute)},
			})
			m := newPropModel(specs)
			streams := make([]*stream, len(specs))
			for i := range specs {
				streams[i] = fx.connect(t, i, "")
			}
			for i := range steps {
				fx.step(t, r, m, i)
			}
			for i, v := range m.views {
				t.Run(fmt.Sprintf("view %d %v", i, specs[i].kinds), func(t *testing.T) {
					fx.checkStream(t, i, v, streams[i])
					fx.checkFresh(t, i, v)
					fx.checkState(t, i, v)
					fx.checkCatchUps(t, r, m, i, v)
				})
			}
		})
	}
}

// checkStream reads every frame the model expects on the view's stream,
// each at the next raw id of its own hub.
func (fx *fixture) checkStream(t *testing.T, vi int, v *propView, s *stream) {
	t.Helper()
	for j, want := range v.frames {
		f := s.next(t)
		if c := cursor(t, f.ID); c.Epoch != s.hello.Epoch || c.Offset != v.opens()+uint64(j)+1 {
			t.Fatalf("frame %d id %s, want offset %d of hub %s", j, f.ID, v.opens()+uint64(j)+1, s.hello.Epoch)
		}
		if want.event != "" {
			if f.Event != want.event || f.Data != want.data {
				t.Fatalf("frame %d %+v, want %s %s", j, f, want.event, want.data)
			}
			continue
		}
		w := want.changed
		w.Epoch = fx.epoch(t, vi, w.Source)
		got := changed(t, f)
		if got.Source != w.Source || got.Epoch != w.Epoch || got.Rev != w.Rev || !slices.Equal(got.Kinds, w.Kinds) {
			t.Fatalf("frame %d %+v, want %+v", j, got, w)
		}
	}
	head := v.opens() + uint64(len(v.frames))
	if got := fx.feed.heads()[vi]; got != head {
		t.Errorf("hub head %d, want %d: one per open and per expected frame", got, head)
	}
}

// checkFresh connects anew and checks the hello's floor and head and the
// listening frame's epochs and floors.
func (fx *fixture) checkFresh(t *testing.T, vi int, v *propView) {
	t.Helper()
	s := fx.connect(t, vi, "")
	head := v.opens() + uint64(len(v.frames))
	var floor uint64
	if head > 0 {
		floor = 1
	}
	if head > propReplay {
		floor = head - propReplay + 1
	}
	if s.hello.Head != head || s.hello.Floor != floor {
		t.Errorf("fresh hello floor %d head %d, want %d and %d", s.hello.Floor, s.hello.Head, floor, head)
	}
	want := feedwire.Listening{Wire: testWire, Sources: []feedwire.ListeningSource{}}
	for _, src := range fixtureSources {
		if v.holdsAny(src.kinds) {
			want.Sources = append(want.Sources, feedwire.ListeningSource{Source: src.name, Epoch: fx.epoch(t, vi, src.name), Floors: v.floors[src.name]})
		}
	}
	wantListening(t, s.listening, want)
}

// checkState checks the view's revision and floors of every source it
// holds.
func (fx *fixture) checkState(t *testing.T, vi int, v *propView) {
	t.Helper()
	for _, src := range fixtureSources {
		if !v.holdsAny(src.kinds) {
			continue
		}
		got := fx.feed.stateOf(t, vi, src.name)
		if got.rev != v.rev[src.name] || !maps.Equal(got.floors, v.floors[src.name]) {
			t.Errorf("%s: rev %d floors %v, want %d and %v", src.name, got.rev, got.floors, v.rev[src.name], v.floors[src.name])
		}
	}
}

// checkCatchUps asks the view's catch-up of each logged source it holds
// from 0 and from a random revision, and for a kind of the source it does
// not hold.
func (fx *fixture) checkCatchUps(t *testing.T, r *rand.Rand, m *propModel, vi int, v *propView) {
	t.Helper()
	for _, src := range fixtureSources {
		if !src.logged || !v.holdsAny(src.kinds) {
			continue
		}
		for _, since := range []uint64{0, r.Uint64N(v.rev[src.name] + 1)} {
			a := fx.catchUp(t, vi, src.name, since)
			wantPartial(t, &a, v.rev[src.name])
			upserts, removed, signals := m.wantCatchUp(v, src.name, since)
			got := map[string][]string{}
			for k := range a.upserts {
				got[k] = rowNames(&a, k)
				slices.Sort(got[k])
			}
			gotRemoved := map[string][]string{}
			for k, keys := range a.removed {
				gotRemoved[k] = slices.Sorted(slices.Values(keys))
			}
			if !maps.EqualFunc(got, upserts, slices.Equal) || !maps.EqualFunc(gotRemoved, removed, slices.Equal) || !slices.Equal(a.signals, signals) {
				t.Errorf("%s since %d: upserts %v removed %v signals %v, want %v, %v and %v", src.name, since, got, gotRemoved, a.signals, upserts, removed, signals)
			}
		}
		for _, k := range src.kinds {
			if v.kinds[k] {
				continue
			}
			_, err := fx.feed.catchUp(t.Context(), vi, &catchUpRequest{source: src.name, epoch: fx.epoch(t, vi, src.name), kinds: []string{k}})
			if fe := (*fieldError)(nil); !errors.As(err, &fe) || fe.field != "kinds" || fe.code != codeForbidden {
				t.Errorf("catch-up of %s kind %s, which the view does not hold: %v, want kinds forbidden", src.name, k, err)
			}
		}
	}
}

// propRowsKinds maps each Rows kind of the fixture to its table.
var propRowsKinds = map[string]string{"runs": "runs", "messages": "messages"}

// wantCatchUp is the catch-up of source for v since its view revision
// since: every commit after the one that made since, the view's kinds
// only; each named row at its current state, the other kinds as signals.
func (m *propModel) wantCatchUp(v *propView, source string, since uint64) (upserts, removed map[string][]string, signals []string) {
	upserts, removed = map[string][]string{}, map[string][]string{}
	keys := map[string]map[string]bool{}
	sig := map[string]bool{}
	for _, c := range m.commits[source][v.at[source][since]+1:] {
		for k := range c.signals {
			sig[k] = sig[k] || v.kinds[k]
		}
		for k, rows := range c.rows {
			if !v.kinds[k] {
				continue
			}
			if keys[k] == nil {
				keys[k] = map[string]bool{}
			}
			for _, key := range rows {
				keys[k][key] = true
			}
		}
	}
	for k, set := range keys {
		for key := range set {
			if name, ok := m.tables[propRowsKinds[k]][key]; ok {
				upserts[k] = append(upserts[k], name)
			} else {
				removed[k] = append(removed[k], key)
			}
		}
		slices.Sort(upserts[k])
		slices.Sort(removed[k])
	}
	var names []string
	for k, held := range sig {
		if held {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	return upserts, removed, names
}
