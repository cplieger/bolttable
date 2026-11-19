package settingstore

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/changefeed"
)

// Store is one settings document over its file. Every open of the file's
// handle reads the document afresh.
type Store[D any] struct {
	c       *engineConfig[D]
	table   *bolttable.Table[string, []byte]
	audit   func(context.Context, *bolttable.Tx, Entry) error
	logger  *slog.Logger
	state   atomic.Pointer[opened[D]]
	changed atomic.Pointer[chan struct{}]
	env     []envValue
	shape   *shape
	// elsewhere lists the paths env sets, sorted.
	elsewhere []string
	// sources maps each path env sets to the variable that sets it.
	sources map[string]string
	// runner makes the derive runs; nil when the store derives nothing.
	runner *runner[D]
	// hold is what quiesce holds; mu guards it.
	hold quietHold
	// seq numbers each state replace installs, so a save knows which run
	// read its commit: tags have no order across opens. mu guards it.
	seq uint64
	// mu serializes the writes and the open hook, so a write's state is
	// never replaced by an older one and a write reads the state its file
	// holds.
	mu sync.Mutex
	// started is set by the hook of the handle's first Open, whether or not
	// that open succeeds; every later open keeps the "process" marks the
	// file holds.
	started atomic.Bool
}

// opened is what one open of the handle read.
type opened[D any] struct {
	// stored is the document as the file holds it, its secrets opened and
	// no environment value applied.
	stored     D
	snap       Snapshot[D]
	row        *row
	unreadable []string
	epoch      [16]byte
	// seq is the state's number, set by replace.
	seq uint64
}

// Snapshot is the document as a read answers it.
type Snapshot[D any] struct {
	// Document holds the environment's value at every path SetElsewhere
	// lists.
	Document D
	// RestartPending maps each changed path not yet in effect to the
	// component it waits for: "process" waits for the next start.
	RestartPending map[string]string
	// Components describes each component RestartPending names.
	Components map[string]Component
	// SetElsewhere maps each path the environment sets to the variable
	// that sets it.
	SetElsewhere map[string]string
	// Changed holds each section's last write time, in UTC: a save of any
	// of its members moves it, an import and an upgrade keep it, and the
	// first write of the file sets every section's. Nil while the handle
	// is closed.
	Changed map[string]time.Time
	tags    map[string]tag
	// Revision is the document's own, moved by every write; 0 while the
	// handle is closed.
	Revision uint64
}

// open checks c and registers the store's hooks on c.live and the derive
// handle, neither of which may have opened yet, and starts the derive
// runner, which Close stops.
func open[D any](c *engineConfig[D]) (*Store[D], error) {
	sh, err := c.check()
	if err != nil {
		return nil, err
	}
	env, paths, err := c.readEnv(sh)
	if err != nil {
		return nil, err
	}
	sources := make(map[string]string, len(paths))
	for _, p := range paths {
		sources[p] = c.env[p]
	}
	s := &Store[D]{c: c, table: c.table, audit: c.audit, logger: c.logger, env: env, elsewhere: paths, sources: sources, shape: sh}
	if s.table == nil {
		s.table = documentTable
	}
	if s.audit == nil {
		s.audit = appendAudit
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	ch := make(chan struct{})
	s.changed.Store(&ch)
	c.live.OnOpen(s.onOpen)
	if c.derive != nil {
		s.runner = newRunner(c.derive)
		c.derive.live.OnOpen(func(*bolttable.DB) error {
			s.runner.opened()
			return nil
		})
		go s.derive()
	}
	return s, nil
}

// Current answers the document as the last open or write left it, or the
// defaults while the handle is closed. The answer is the caller's own copy.
func (s *Store[D]) Current() Snapshot[D] {
	if o := s.open(); o != nil {
		return o.snap.clone()
	}
	doc := s.c.defaults()
	s.applyEnv(&doc)
	return Snapshot[D]{Document: doc, SetElsewhere: maps.Clone(s.sources), Components: map[string]Component{}}
}

// Changed answers a channel closed at the next replace of Current's
// document: an open, or a write's commit.
func (s *Store[D]) Changed() <-chan struct{} { return *s.changed.Load() }

// Unreadable answers the secret paths that did not open under the store's
// sealer at the handle's last open; none while the handle is closed.
func (s *Store[D]) Unreadable() []string {
	if o := s.open(); o != nil {
		return slices.Clone(o.unreadable)
	}
	return nil
}

// Version answers the schema version this build writes and reads.
func (s *Store[D]) Version() int { return s.c.version }

// Kind answers the change kind of the document's table, named the store's
// kind.
func (s *Store[D]) Kind() changefeed.Kind { return changefeed.Signal(s.c.kind, s.table) }

// open answers the last open's state, nil while the handle is closed.
func (s *Store[D]) open() *opened[D] {
	if s.c.live.Err() != nil {
		return nil
	}
	return s.state.Load()
}

// replace numbers o and makes it what Current answers, then wakes
// Changed's waiters; s.mu is held.
func (s *Store[D]) replace(o *opened[D]) {
	s.seq++
	o.seq = s.seq
	s.state.Store(o)
	next := make(chan struct{})
	close(*s.changed.Swap(&next))
}

func (sn *Snapshot[D]) clone() Snapshot[D] {
	return Snapshot[D]{
		Document:       cloneDoc(&sn.Document),
		RestartPending: maps.Clone(sn.RestartPending),
		Components:     maps.Clone(sn.Components),
		Changed:        maps.Clone(sn.Changed),
		tags:           sn.tags,
		SetElsewhere:   maps.Clone(sn.SetElsewhere),
		Revision:       sn.Revision,
	}
}

// onOpen reads the document of the file db just opened. Its error closes
// the handle, classed by bolttable.OpenFailure from what it wraps.
func (s *Store[D]) onOpen(db *bolttable.DB) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Err is nil inside a Swap's reopen and set inside an Open, so a swap
	// bringing in a file after a failed first Open is never the start.
	start := s.c.live.Err() != nil && !s.started.Swap(true)
	o, err := s.load(context.Background(), db, start)
	if err != nil {
		return fmt.Errorf("settingstore %s: %w", s.c.name, err)
	}
	s.replace(o)
	if s.runner != nil {
		s.runner.opened()
	}
	return nil
}

// load reads the document of db; start drops its "process" marks.
func (s *Store[D]) load(ctx context.Context, db *bolttable.DB, start bool) (*opened[D], error) {
	var raw []byte
	var found bool
	if err := db.View(ctx, func(r *bolttable.ReadTx) error {
		var err error
		raw, found, err = s.table.Get(r, documentKey)
		return err
	}); err != nil {
		return nil, err
	}
	if !found {
		return s.writeFirst(ctx, db)
	}
	r, err := decodeRow(raw)
	if err != nil {
		return nil, err
	}
	stored := *r.Schema
	doc, unreadable, err := s.readDocument(r)
	if err != nil {
		return nil, err
	}
	var entry *Entry
	var copyPath string
	if stored < s.c.version {
		if entry, copyPath, err = s.upgrade(ctx, db, r, &doc, stored); err != nil {
			return nil, err
		}
	}
	if dropped := start && dropProcessMarks(r); dropped || entry != nil {
		if err := s.putRow(ctx, db, r, entry); err != nil {
			return nil, err
		}
	}
	if entry != nil {
		s.logger.Info("settingstore: upgraded the document", "store", s.c.name, "from", stored, "to", s.c.version, "copy", copyPath)
	}
	return s.build(db.Epoch(), r, doc, unreadable), nil
}

// readDocument reads r's document at this build's schema, upgrading r in
// memory from a lower one, and opens its secrets, answering the paths that
// read unreadable.
func (s *Store[D]) readDocument(r *row) (doc D, unreadable []string, err error) {
	switch stored := *r.Schema; {
	case stored > s.c.version:
		return doc, nil, fmt.Errorf("%w: the document is at schema %d, this build reads %d", bolttable.ErrNewerBuild, stored, s.c.version)
	case stored < s.c.version:
		if uerr := s.upgradeRow(r); uerr != nil {
			return doc, nil, uerr
		}
	}
	if doc, err = s.decodeDocument(r); err != nil {
		return doc, nil, err
	}
	unreadable = s.c.openSealed(&doc)
	if len(unreadable) > 0 {
		s.logger.Warn("settingstore: stored secrets did not open and read unreadable until entered again",
			"store", s.c.name, "paths", unreadable)
	}
	return doc, unreadable, nil
}

// writeFirst writes the first document of an empty file: the migration's,
// or the defaults.
func (s *Store[D]) writeFirst(ctx context.Context, db *bolttable.DB) (*opened[D], error) {
	doc, op, err := s.firstDocument(ctx, db)
	if err != nil {
		return nil, err
	}
	if failed, serr := s.c.sealSecrets(&doc); serr != nil {
		s.logger.Error("settingstore: a secret did not seal, so the first document was not written",
			"store", s.c.name, "paths", failed)
		return nil, serr
	}
	enc, err := json.Marshal(&doc, storedJSON)
	if err != nil {
		return nil, fmt.Errorf("encode the document: %w", err)
	}
	if len(enc) > maxDocument {
		return nil, formatError("the first document, from %s, is over 1 MiB encoded", op)
	}
	version := s.c.version
	now := time.Now().UTC()
	r := &row{
		Schema: &version, Revision: 1, Sections: map[string]uint64{}, Changed: map[string]time.Time{},
		Marks: map[string]string{}, Components: map[string]Component{}, Document: enc,
	}
	for i := range s.c.sections {
		r.Sections[s.c.sections[i].name] = 1
		r.Changed[s.c.sections[i].name] = now
	}
	if err := s.putRow(ctx, db, r, &Entry{At: now, Op: op, Revision: 1}); err != nil {
		return nil, err
	}
	return s.build(db.Epoch(), r, doc, nil), nil
}

// firstDocument answers the migration's document, refused as ErrFormat
// when a section's validator refuses it, or the defaults when there is no
// migration or nothing to migrate.
func (s *Store[D]) firstDocument(ctx context.Context, db *bolttable.DB) (doc D, op string, err error) {
	defaults := s.c.defaults()
	m := s.c.migrate
	if m == nil {
		return defaults, "defaults", nil
	}
	doc, found, err := m.Read()
	switch {
	case err != nil:
		return doc, "", fmt.Errorf("migration from %s: %w", m.From, err)
	case !found:
		return defaults, "defaults", nil
	}
	fes, err := s.validateIn(ctx, db, &doc, &defaults)
	switch {
	case err != nil:
		return doc, "", err
	case len(fes) > 0:
		return doc, "", formatError("the document migrated from %s is refused: %s", m.From, describe(fes))
	}
	return doc, "migration", nil
}

// validateAll answers every section validator's field errors, each
// reading the file through tx.
func (s *Store[D]) validateAll(ctx context.Context, tx *bolttable.ReadTx, next, prev *D) []fieldError {
	var fes []fieldError
	for i := range s.c.sections {
		if v := s.c.sections[i].validate; v != nil {
			fes = append(fes, v(ctx, tx, next, prev)...)
		}
	}
	return fes
}

// validateIn is validateAll in a read transaction of db.
func (s *Store[D]) validateIn(ctx context.Context, db *bolttable.DB, next, prev *D) ([]fieldError, error) {
	var fes []fieldError
	err := db.View(ctx, func(tx *bolttable.ReadTx) error {
		fes = s.validateAll(ctx, tx, next, prev)
		return nil
	})
	return fes, err
}

// describe names each field error's path and code, never its message,
// which may quote a value.
func describe(fes []fieldError) string {
	parts := make([]string, 0, len(fes))
	for _, fe := range fes {
		parts = append(parts, fe.Path+" "+fe.Code)
	}
	return strings.Join(parts, ", ")
}

// putRow writes r, and e when set, in one transaction of db.
func (s *Store[D]) putRow(ctx context.Context, db *bolttable.DB, r *row, e *Entry) error {
	return db.Update(ctx, func(tx *bolttable.Tx) error { return s.writeRow(ctx, tx, r, e) })
}

// dropProcessMarks deletes r's "process" marks, which the process's first
// open has taken, reporting whether there was one.
func dropProcessMarks(r *row) bool {
	n := len(r.Marks)
	maps.DeleteFunc(r.Marks, func(_, component string) bool { return component == "process" })
	return len(r.Marks) != n
}

// build is the state r holds under the open of epoch, stored being r's
// document.
func (s *Store[D]) build(epoch [16]byte, r *row, stored D, unreadable []string) *opened[D] {
	token := openToken(epoch)
	tags := make(map[string]tag, len(r.Sections))
	for name, rev := range r.Sections {
		tags[name] = tag{open: token, rev: rev}
	}
	doc := cloneDoc(&stored)
	s.applyEnv(&doc)
	return &opened[D]{
		epoch:      epoch,
		row:        r,
		stored:     stored,
		unreadable: unreadable,
		snap: Snapshot[D]{
			Document:       doc,
			RestartPending: maps.Clone(r.Marks),
			Components:     s.components(r),
			Changed:        maps.Clone(r.Changed),
			tags:           tags,
			SetElsewhere:   s.sources,
			Revision:       r.Revision,
		},
	}
}
