package changefeed

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/bits"
	"slices"
	"unicode/utf8"

	"github.com/cplieger/bolttable"
)

const (
	// catchUpPage is how many changes one Since call of a catch-up reads.
	catchUpPage = 1000

	defaultMaxSubjects = 5000
	defaultMaxAnswer   = 4 << 20
)

// catchUpRequest is a decoded catch-up query: the view position since which
// the reader asks, and the kinds it asks for, every held one when empty.
type catchUpRequest struct {
	source string
	epoch  string
	kinds  []string
	since  uint64
}

// catchUpAnswer is what a catch-up found, by kind name. A full answer holds
// no rows, removals or signals.
type catchUpAnswer struct {
	upserts map[string][]any
	removed map[string][]string
	source  string
	epoch   string
	signals []string
	rev     uint64
	full    bool
}

// Field codes of a refused catch-up query.
const (
	codeMalformed = "malformed"
	codeForbidden = "forbidden"
)

// fieldError is a catch-up query field the feed refuses: code is
// codeMalformed for a source that is no logged source, and codeForbidden
// for a source the view holds no kind of or a kind it does not hold.
type fieldError struct {
	field string
	code  string
}

func (e *fieldError) Error() string {
	return fmt.Sprintf("changefeed: catch-up query field %s: %s", e.field, e.code)
}

// catchUp answers q for view vi in one read transaction of q's source.
func (f *Feed) catchUp(ctx context.Context, vi int, q *catchUpRequest) (catchUpAnswer, error) {
	if vi < 0 || vi >= len(f.views) {
		return catchUpAnswer{}, fmt.Errorf("changefeed: catch-up for view %d of %d", vi, len(f.views))
	}
	v := f.views[vi]
	s, err := f.catchUpSource(v, q.source)
	if err != nil {
		return catchUpAnswer{}, err
	}
	asked, err := s.asked(v, q.kinds)
	if err != nil {
		return catchUpAnswer{}, err
	}
	live := s.handle()
	if live == nil {
		return catchUpAnswer{}, errNotStarted
	}
	var a catchUpAnswer
	err = live.View(ctx, func(r *bolttable.ReadTx) error {
		var cerr error
		a, cerr = f.catchUpIn(r, v, s, asked, q)
		return cerr
	})
	return a, err
}

// catchUpSource is the logged source name, which v holds a kind of.
func (f *Feed) catchUpSource(v *view, name string) (*source, error) {
	s := f.byName[name]
	switch {
	case s == nil || !s.spec.logged:
		return nil, &fieldError{field: "source", code: codeMalformed}
	case v.at[s.index] == nil:
		return nil, &fieldError{field: "source", code: codeForbidden}
	}
	return s, nil
}

// asked is the mask of kinds, each one of s that v holds; every held kind of
// s when kinds is empty.
func (s *source) asked(v *view, kinds []string) (uint64, error) {
	held := v.kinds & s.mask()
	if len(kinds) == 0 {
		return held, nil
	}
	var asked uint64
	for _, name := range kinds {
		i := slices.Index(s.names, name)
		if i < 0 || held&(1<<(s.first+i)) == 0 {
			return 0, &fieldError{field: "kinds", code: codeForbidden}
		}
		asked |= 1 << (s.first + i)
	}
	return asked, nil
}

// catchUpIn answers in r: the view's position at r's head, then each asked
// kind's rows, removals and signals since q's view revision.
func (f *Feed) catchUpIn(r *bolttable.ReadTx, v *view, s *source, asked uint64, q *catchUpRequest) (catchUpAnswer, error) {
	head, err := r.Rev()
	if err != nil {
		return catchUpAnswer{}, err
	}
	pos, err := v.position(s.index, q.epoch, q.since, head)
	if err != nil {
		return catchUpAnswer{}, err
	}
	a := catchUpAnswer{source: s.spec.Name, epoch: pos.epoch, rev: pos.rev, full: true}
	if !pos.known {
		return a, nil
	}
	c := collector{s: s, asked: asked, seen: map[string]struct{}{}, max: f.maxSubjects}
	full, err := c.read(r, pos.after)
	if err != nil {
		return catchUpAnswer{}, err
	}
	if !full {
		full, err = f.fill(r, &a, &c)
		if err != nil {
			return catchUpAnswer{}, err
		}
	}
	if full {
		return catchUpAnswer{source: a.source, epoch: a.epoch, rev: a.rev, full: true}, nil
	}
	a.full = false
	for b := c.signals; b != 0; b &= b - 1 {
		a.signals = append(a.signals, s.names[bits.TrailingZeros64(b)-s.first])
	}
	slices.Sort(a.signals)
	return a, nil
}

// collector gathers a catch-up's row subjects, each once in first-seen
// order, and its signal kinds.
type collector struct {
	s       *source
	seen    map[string]struct{}
	rows    []rowRef
	asked   uint64
	signals uint64
	max     int
}

type rowRef struct {
	kind    *kindSpec
	subject bolttable.Subject
}

// read pages the log after store revision after; full when the log cannot
// answer from it or the distinct row subjects pass the cap.
func (c *collector) read(r *bolttable.ReadTx, after uint64) (full bool, err error) {
	for {
		page, err := r.Since(after, catchUpPage)
		if err != nil || page.Full {
			return page.Full, err
		}
		for i := range page.Changes {
			if c.add(&page.Changes[i]) {
				return true, nil
			}
		}
		if !page.More {
			return false, nil
		}
		after = page.Changes[len(page.Changes)-1].Rev
	}
}

// add takes ch's subjects and marks of asked kinds; true once the distinct
// row subjects pass the cap.
func (c *collector) add(ch *bolttable.Change) bool {
	for _, sub := range ch.Subjects {
		if len(sub) == 0 {
			continue
		}
		if sub[0] == bolttable.SyntheticPrefix {
			if c.addSynthetic(sub) {
				return true
			}
			continue
		}
		if c.addTable(sub) {
			return true
		}
	}
	for _, m := range ch.Marks {
		c.signals |= c.s.claims.marks[m] & c.asked
	}
	return false
}

// addSynthetic keeps sub once as a row subject of an asked Roots kind whose
// prefix it starts with, and lists every other asked kind claiming it in the
// signals; true once the distinct row subjects pass the cap.
func (c *collector) addSynthetic(sub bolttable.Subject) bool {
	for _, sb := range c.s.claims.synthetic {
		bit := sb.bit & c.asked
		if bit == 0 || !bytes.HasPrefix(sub[1:], sb.prefix) {
			continue
		}
		k := c.s.kinds[bits.TrailingZeros64(bit)-c.s.first]
		if k.rows == nil || !k.rows.synthetic || !bytes.HasPrefix(sub[1:], k.rows.prefix) {
			c.signals |= bit
			continue
		}
		if c.addRow(k, sub) {
			return true
		}
	}
	return false
}

// addTable keeps a row subject of an asked Rows kind once, or lists an asked
// Signal kind; true once the distinct row subjects pass the cap.
func (c *collector) addTable(sub bolttable.Subject) bool {
	bit := c.s.claims.tables[sub[0]] & c.asked
	if bit == 0 {
		return false
	}
	k := c.s.kinds[bits.TrailingZeros64(bit)-c.s.first]
	if k.rows == nil {
		c.signals |= bit
		return false
	}
	return c.addRow(k, sub)
}

// addRow keeps sub once as a row subject of k; true once the distinct row
// subjects pass the cap.
func (c *collector) addRow(k *kindSpec, sub bolttable.Subject) bool {
	if _, dup := c.seen[string(sub)]; dup {
		return false
	}
	c.seen[string(sub)] = struct{}{}
	if len(c.seen) > c.max {
		return true
	}
	c.rows = append(c.rows, rowRef{kind: k, subject: sub})
	return false
}

// fill reads each collected row once into a; full once the encoded rows and
// removed keys pass the answer cap.
func (f *Feed) fill(r *bolttable.ReadTx, a *catchUpAnswer, c *collector) (full bool, err error) {
	size := 0
	for _, ref := range c.rows {
		got, err := f.readRow(r, a.source, ref)
		if err != nil {
			return false, err
		}
		if size += got.size + 1; size > f.maxAnswer {
			return true, nil
		}
		if got.found {
			a.upserts = addTo(a.upserts, ref.kind.name, got.row)
		} else {
			a.removed = addTo(a.removed, ref.kind.name, got.key)
		}
	}
	return false, nil
}

// readRowResult is one row subject's answer: its row when found, else its
// removed key, and the bytes either encodes to.
type readRowResult struct {
	row   any
	key   string
	size  int
	found bool
}

// readRow reads ref's row. A row that cannot be read or projected, or whose
// key text the wire cannot carry, fails the catch-up, logged here: bolttable
// wrote every subject, so one whose key or row does not decode is a corrupt
// store, and the app's own error leaves no answer to give.
func (f *Feed) readRow(r *bolttable.ReadTx, source string, ref rowRef) (readRowResult, error) {
	key, row, found, err := ref.kind.rows.read(r, ref.subject)
	if err == nil && (key == "" || !utf8.ValidString(key)) {
		err = fmt.Errorf("key function answered %q, which is empty or not UTF-8", key)
	}
	if err != nil {
		f.logger.Error("changefeed: a catch-up row cannot be read", "source", source, "kind", ref.kind.name, "subject", hex.EncodeToString(ref.subject), "err", err)
		return readRowResult{}, fmt.Errorf("changefeed: catch-up of kind %q of source %q: %w", ref.kind.name, source, err)
	}
	var enc []byte
	if found {
		enc, err = json.Marshal(row)
	} else {
		enc, err = json.Marshal(key)
	}
	if err != nil {
		return readRowResult{}, fmt.Errorf("changefeed: catch-up of kind %q of source %q: encode: %w", ref.kind.name, source, err)
	}
	return readRowResult{row: row, key: key, size: len(enc), found: found}, nil
}

func addTo[T any](m map[string][]T, name string, v T) map[string][]T {
	if m == nil {
		m = map[string][]T{}
	}
	m[name] = append(m[name], v)
	return m
}
