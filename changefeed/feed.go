package changefeed

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2"
)

// Feed announces the commits of its sources on one stream hub per view.
type Feed struct {
	logger *slog.Logger
	byName map[string]*source
	// audience maps each declared app event to the views whose readers
	// may hear it.
	audience map[string][]int
	viewOf   func(*http.Request) (int, error)
	refuse   func(w http.ResponseWriter, r *http.Request, code string)
	// wake asks the signal goroutine to commit the pending flags; a send
	// that finds it full is already answered.
	wake       chan struct{}
	sources    []*source
	views      []*view
	hubOptions []sse.Option
	signals    signalRun
	hubs       hubState
	// maxSubjects and maxAnswer bound a catch-up's distinct row subjects
	// and its encoded rows, in bytes; past either it answers full.
	maxSubjects int
	maxAnswer   int
	// key keys every wire epoch, so an epoch is new at each process start
	// and names nothing shared between views.
	key [32]byte
}

// engineConfig is what the feed is built from: its sources in the table's
// order, its views, its app events and how a stream request finds its view.
type engineConfig struct {
	logger *slog.Logger
	// viewOf answers the index in views of a stream request's view, or an
	// error naming the request's shape when no view holds it.
	viewOf func(*http.Request) (int, error)
	// refuse writes code's error answer before any stream byte: codeInternal
	// or codeMaintenance.
	refuse      func(w http.ResponseWriter, r *http.Request, code string)
	sources     []sourceSpec
	views       []viewSpec
	events      []string     // the app events views may name
	hubOptions  []sse.Option // applied to every view's hub
	maxSubjects int          // 0 is defaultMaxSubjects
	maxAnswer   int          // 0 is defaultMaxAnswer
}

// sourceSpec is one source of the feed: a logged source's Source, or an
// unlogged source's name and parts.
type sourceSpec struct {
	Source
	parts  []string
	logged bool
}

func logged(s Source) sourceSpec { return sourceSpec{Source: s, logged: true} }

func unlogged(name string, parts ...string) sourceSpec {
	return sourceSpec{Name: name, parts: parts}
}

// viewSpec is one view: the kinds and the app events its readers hear.
type viewSpec struct {
	kinds  []string
	events []string
}

// source is one source's kinds, as bits of the feed's kind mask, and the
// views holding any of them.
type source struct {
	// claims maps a logged source's commit to its kinds.
	claims claimBits
	live   *bolttable.Live // a logged source's handle, set by Start
	names  []string        // the source's kinds; kind i is bit first+i of a mask
	sorted []int           // the indices of names in name order
	kinds  []*kindSpec     // a logged source's kinds, in names' order
	// signalMarks holds, per kind, the mark Feed.Signal commits; "" for a
	// kind that claims no mark.
	signalMarks []string
	views       []int
	spec        sourceSpec
	// pending holds the mask bit of each kind Feed.Signal flagged and no
	// commit has carried yet.
	pending atomic.Uint64
	index   int
	first   int
	mu      sync.Mutex
	bootID  [16]byte // an unlogged source's epoch input
	wired   bool     // OnCommit was asked for the source
	// started and warned: Start registered the hook; the WARN for
	// Retention 0 was written.
	started bool
	warned  bool
}

// claimBits is each claim of a logged source as its kind's mask bit.
type claimBits struct {
	tables    map[byte]uint64
	marks     map[string]uint64
	synthetic []syntheticBit
}

type syntheticBit struct {
	prefix []byte
	bit    uint64
}

func newFeed(c *engineConfig) (*Feed, error) {
	if err := errors.Join(checkSources(c.sources), checkStream(c)); err != nil {
		return nil, err
	}
	f := &Feed{
		logger: c.logger, byName: map[string]*source{}, audience: map[string][]int{},
		viewOf: c.viewOf, refuse: c.refuse, hubOptions: slices.Clone(c.hubOptions),
		maxSubjects: c.maxSubjects, maxAnswer: c.maxAnswer, wake: make(chan struct{}, 1),
	}
	if f.logger == nil {
		f.logger = slog.Default()
	}
	if f.maxSubjects == 0 {
		f.maxSubjects = defaultMaxSubjects
	}
	if f.maxAnswer == 0 {
		f.maxAnswer = defaultMaxAnswer
	}
	rand.Read(f.key[:])
	bits := map[string]uint64{}
	for i := range c.sources {
		s := f.addSource(&c.sources[i], len(bits))
		for j, name := range s.names {
			bits[name] = 1 << (s.first + j)
		}
	}
	for _, name := range c.events {
		f.audience[name] = nil
	}
	if err := f.addViews(c.views, bits); err != nil {
		return nil, err
	}
	for _, s := range f.sources {
		if !s.spec.logged {
			f.startUnlogged(s)
		}
	}
	return f, nil
}

// checkStream refuses an engine with no way to place or refuse a stream
// request.
func checkStream(c *engineConfig) error {
	var errs []error
	if c.viewOf == nil {
		errs = append(errs, errors.New("changefeed: no view lookup for stream requests"))
	}
	if c.refuse == nil {
		errs = append(errs, errors.New("changefeed: no refusal writer for stream requests"))
	}
	return errors.Join(errs...)
}

func (f *Feed) addSource(spec *sourceSpec, first int) *source {
	s := &source{spec: *spec, names: spec.kindNames(), index: len(f.sources), first: first}
	s.sorted = make([]int, len(s.names))
	for i := range s.sorted {
		s.sorted[i] = i
	}
	slices.SortFunc(s.sorted, func(a, b int) int { return strings.Compare(s.names[a], s.names[b]) })
	if spec.logged {
		s.claims = claimBits{tables: map[byte]uint64{}, marks: map[string]uint64{}}
		for i, k := range spec.Kinds {
			bit := uint64(1) << (first + i)
			c := k.claims()
			s.kinds = append(s.kinds, c)
			s.signalMarks = append(s.signalMarks, c.signalMark())
			for _, p := range c.tables {
				s.claims.tables[p] = bit
			}
			for _, m := range c.marks {
				s.claims.marks[m] = bit
			}
			for _, p := range c.synthetic {
				s.claims.synthetic = append(s.claims.synthetic, syntheticBit{prefix: p, bit: bit})
			}
		}
	} else {
		rand.Read(s.bootID[:])
	}
	f.sources = append(f.sources, s)
	f.byName[s.spec.Name] = s
	return s
}

// addViews builds every view, each with its own hub.
func (f *Feed) addViews(specs []viewSpec, bits map[string]uint64) error {
	var errs []error
	for i, vs := range specs {
		v, err := f.addView(vs, bits)
		if err != nil {
			errs = append(errs, fmt.Errorf("changefeed: view %d: %w", i, err))
			continue
		}
		f.views = append(f.views, v)
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	for _, v := range f.views {
		h, err := f.newHub()
		if err != nil {
			return fmt.Errorf("changefeed: hub options: %w", err)
		}
		v.hub = h
	}
	return nil
}

// addView builds a view over the kinds and app events named in vs and gives
// it a state for each source it holds a kind of.
func (f *Feed) addView(vs viewSpec, bits map[string]uint64) (*view, error) {
	v := &view{at: make([]*viewSource, len(f.sources)), index: len(f.views)}
	rand.Read(v.id[:])
	for _, name := range vs.kinds {
		bit, ok := bits[name]
		if !ok {
			return nil, fmt.Errorf("kind %q is declared by no source", name)
		}
		v.kinds |= bit
	}
	for _, name := range vs.events {
		views, ok := f.audience[name]
		if !ok {
			return nil, fmt.Errorf("app event %q is not declared", name)
		}
		if !slices.Contains(views, v.index) {
			f.audience[name] = append(views, v.index)
		}
	}
	for _, s := range f.sources {
		if v.kinds&s.mask() == 0 {
			continue
		}
		v.at[s.index] = &viewSource{floors: make([]uint64, len(s.names))}
		s.views = append(s.views, len(f.views))
	}
	return v, nil
}

// mask is every kind bit of s.
func (s *source) mask() uint64 {
	return (uint64(1)<<len(s.names) - 1) << s.first
}

// of answers the kinds c touches: each subject's table or synthetic claim,
// and each mark's.
func (c *claimBits) of(ch *bolttable.Change) uint64 {
	var touched uint64
	for _, sub := range ch.Subjects {
		if len(sub) == 0 {
			continue
		}
		if sub[0] != bolttable.SyntheticPrefix {
			touched |= c.tables[sub[0]]
			continue
		}
		for _, sb := range c.synthetic {
			if bytes.HasPrefix(sub[1:], sb.prefix) {
				touched |= sb.bit
			}
		}
	}
	for _, m := range ch.Marks {
		touched |= c.marks[m]
	}
	return touched
}

// OnCommit returns the callback to set as the source's Options.OnCommit,
// chained with the app's own under the same rules. Each change moves, by
// one, the revision of every view holding a kind it touches. A source that
// is not a logged source of the feed is logged at ERROR and its callback
// does nothing.
func (f *Feed) OnCommit(name string) func(bolttable.Change) {
	s := f.byName[name]
	if s == nil || !s.spec.logged {
		f.logger.Error("changefeed: OnCommit for a source that is not a logged source of the feed", "source", name)
		return func(bolttable.Change) {}
	}
	s.mu.Lock()
	s.wired = true
	s.mu.Unlock()
	return func(ch bolttable.Change) { f.commit(s, &ch) }
}

func (f *Feed) commit(s *source, ch *bolttable.Change) {
	f.announce(s, s.claims.of(ch), ch.Rev)
}

// announce counts one commit or Bump of source s touching the kinds in
// touched, at store revision storeRev, in every view holding one of them.
func (f *Feed) announce(s *source, touched, storeRev uint64) {
	if touched == 0 {
		return
	}
	for _, i := range s.views {
		v := f.views[i]
		if held := v.kinds & touched; held != 0 {
			v.step(f, s, held, storeRev)
		}
	}
}

// Start registers the source's open hook on live, before live's first Open
// (bolttable's OnOpen panics after it). At every open, the first and each
// swap's, the hook gives that source alone a new epoch in every view, with
// view revision 0 at the head it reads, and publishes a listening frame
// naming only that source on each of those views' hubs before any frame of
// the epoch; commits before the first open are not announced. live's
// Options.OnCommit must be the source's OnCommit. The first Start also
// starts the goroutine committing Signal flags, which Shutdown ends.
func (f *Feed) Start(name string, live *bolttable.Live) error {
	s := f.byName[name]
	switch {
	case s == nil:
		return fmt.Errorf("changefeed: Start of source %q, which the feed does not declare", name)
	case !s.spec.logged:
		return fmt.Errorf("changefeed: Start of unlogged source %q, which has no store", name)
	case live == nil:
		return fmt.Errorf("changefeed: Start of source %q with a nil Live", name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.started:
		return fmt.Errorf("changefeed: source %q started twice", name)
	case !s.wired:
		return fmt.Errorf("changefeed: Start of source %q before its OnCommit was asked for", name)
	}
	live.OnOpen(func(db *bolttable.DB) error { return f.open(s, db) })
	s.live, s.started = live, true
	f.startSignals()
	f.nudge()
	return nil
}

// handle is the source's Live, nil before Start.
func (s *source) handle() *bolttable.Live {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

// open is a logged source's open hook.
func (f *Feed) open(s *source, db *bolttable.DB) error {
	var head uint64
	err := db.View(context.Background(), func(r *bolttable.ReadTx) error {
		var err error
		head, err = r.Rev()
		return err
	})
	if err != nil {
		return fmt.Errorf("changefeed: source %q: read the head: %w", s.spec.Name, err)
	}
	retention := db.Retention()
	if retention == 0 && s.warnOnce() {
		f.logger.Warn("changefeed: Retention is 0, so every catch-up answers full", "source", s.spec.Name)
	}
	epoch := db.Epoch()
	for _, i := range s.views {
		v := f.views[i]
		v.open(f, s, f.wireEpoch(epoch, v.id), head, retention)
	}
	return nil
}

func (s *source) warnOnce() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	first := !s.warned
	s.warned = true
	return first
}

// startUnlogged gives an unlogged source its one epoch, from its boot id.
func (f *Feed) startUnlogged(s *source) {
	for _, i := range s.views {
		v := f.views[i]
		v.reset(s.index, f.wireEpoch(s.bootID, v.id), 0, -1)
	}
}
