package settingstore

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cplieger/bolttable"
)

// The bounds of the stored document, held on every write of it, and of one
// answer.
const (
	maxDocument    = 1 << 20
	maxFieldErrors = 100
)

// The codes a refused write answers.
const (
	codeStale    = "stale_version"
	codeInvalid  = "settings_invalid"
	codeNotFound = "not_found"
	// codeUnavailable is the recovery catalog's code, named here and
	// declared there.
	codeUnavailable = "store_unavailable"
)

// fieldMalformed is the field code of a value its member does not take.
const fieldMalformed = "malformed"

// refusal is a write the store refused, with the wire code it answers and
// the field errors that caused it.
type refusal struct {
	Code   string
	Fields []fieldError
}

func (r *refusal) Error() string {
	if len(r.Fields) == 0 {
		return "settingstore: " + r.Code
	}
	return "settingstore: " + r.Code + ": " + describe(r.Fields)
}

// invalid answers settings_invalid with at most the envelope's 100 field
// errors.
func invalid(fes []fieldError) *refusal {
	return &refusal{Code: codeInvalid, Fields: fes[:min(len(fes), maxFieldErrors)]}
}

var errNoPersonCheck = errors.New("settingstore: a kept secret's address changed and the save has no person check")

// saveRequest is one section's save: its value replaces the section whole,
// a secret sent as null or left out keeps its stored value, and each secret
// path Clear lists is cleared.
type saveRequest struct {
	// Retarget asks for a person when a kept secret's address changes; nil
	// refuses that save.
	Retarget func(ctx context.Context) error
	// Deadline, when set, ends the save's wait for its derive run
	// deadlineMargin before it.
	Deadline   time.Time
	Section    string
	Credential string
	Value      jsontext.Value
	Clear      []string
	IfMatch    tag
}

// askPerson runs the save's person check, refusing a save that has none.
func (req *saveRequest) askPerson(ctx context.Context) error {
	if req.Retarget == nil {
		return errNoPersonCheck
	}
	return req.Retarget(ctx)
}

// save commits req in one transaction with its audit entry and answers the
// read at the committed revision; Current answers it once committed. With
// derived state it then waits, holding no lock, for the first run that read
// its commit, its derive_pending what waitFor answers. A refused save
// answers a *refusal and writes nothing.
func (s *Store[D]) save(ctx context.Context, req *saveRequest) (readAnswer, error) {
	sec := s.section(req.Section)
	if sec == nil {
		return readAnswer{}, &refusal{Code: codeNotFound}
	}
	next, w, err := s.saveLocked(ctx, sec, req)
	if err != nil {
		return readAnswer{}, err
	}
	committed := time.Now()
	a, err := s.answer(next)
	if err != nil || s.runner == nil {
		return a, err
	}
	got := s.runner.waitFor(ctx, w, waitBound(committed, s.runner.spec.wait, req.Deadline))
	a.DerivePending, a.derived = got.pending, got.result
	return a, nil
}

// saveLocked commits req under s.mu and replaces the state, answering it
// and the waiter of the run that reads it.
func (s *Store[D]) saveLocked(ctx context.Context, sec *sectionSpec[D], req *saveRequest) (*opened[D], *waiter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prior := s.state.Load()
	var next *opened[D]
	err := s.c.live.Update(ctx, func(tx *bolttable.Tx) error {
		var err error
		next, err = s.commit(ctx, tx, sec, req)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	s.replace(next)
	if s.runner == nil {
		return next, nil, nil
	}
	return next, s.runner.saved(prior, next.seq), nil
}

// commit writes req's section into the state the open file holds, which
// s.mu keeps from moving, and answers the state it committed.
func (s *Store[D]) commit(ctx context.Context, tx *bolttable.Tx, sec *sectionSpec[D], req *saveRequest) (*opened[D], error) {
	o := s.state.Load()
	doc := cloneDoc(&o.stored)
	if fe, ok := s.decodeSection(&doc, sec.name, req.Value); !ok {
		return nil, invalid([]fieldError{fe})
	}
	retarget, fes := s.merge(&doc, &o.stored, sec.name, req.Clear)
	if len(fes) > 0 {
		return nil, invalid(fes)
	}
	epoch := s.c.live.Epoch()
	if req.IfMatch != (tag{open: openToken(epoch), rev: o.row.Sections[sec.name]}) {
		return nil, &refusal{Code: codeStale}
	}
	// retarget is decided against the stored document, so only a save at
	// its tag may ask for a person.
	if retarget {
		if err := req.askPerson(ctx); err != nil {
			return nil, err
		}
	}
	if sec.validate != nil {
		prev := cloneDoc(&o.stored)
		if fes := sec.validate(ctx, tx.Read(), &doc, &prev); len(fes) > 0 {
			return nil, invalid(fes)
		}
	}
	if failed, err := s.c.sealSecrets(&doc); err != nil {
		s.logger.Error("settingstore: a secret did not seal, so the save was not written",
			"store", s.c.name, "paths", failed, "err", err)
		return nil, &refusal{Code: codeUnavailable}
	}
	enc, err := json.Marshal(&doc, storedJSON)
	if err != nil {
		return nil, fmt.Errorf("encode the document: %w", err)
	}
	if len(enc) > maxDocument {
		return nil, invalid([]fieldError{{Path: "", Code: "range", Message: "the document is over 1 MiB encoded"}})
	}
	now := time.Now().UTC()
	r := o.row.clone()
	r.Revision++
	r.Sections[sec.name]++
	r.Changed[sec.name] = now
	r.Document = enc
	paths := s.changedPaths(sec.name, &o.stored, &doc)
	if err := sec.mark(r, paths); err != nil {
		return nil, err
	}
	if err := s.writeRow(ctx, tx, r, &Entry{
		At: now, Credential: req.Credential, Op: "save", Section: sec.name,
		Paths: paths, Revision: r.Revision,
	}); err != nil {
		return nil, err
	}
	return s.build(epoch, r, doc, unreadablePaths(&doc)), nil
}

// writeRow writes r, describing only the components its marks name, and
// its audit entry e when set, in tx; ctx is the audit function's.
func (s *Store[D]) writeRow(ctx context.Context, tx *bolttable.Tx, r *row, e *Entry) error {
	pruneComponents(r)
	raw, err := encodeRow(r)
	if err != nil {
		return fmt.Errorf("encode the document row: %w", err)
	}
	if err := s.table.Put(tx, documentKey, &raw); err != nil {
		return err
	}
	if e == nil {
		return nil
	}
	return s.audit(ctx, tx, *e)
}

func (s *Store[D]) section(name string) *sectionSpec[D] {
	for i := range s.c.sections {
		if s.c.sections[i].name == name {
			return &s.c.sections[i]
		}
	}
	return nil
}

// decodeSection replaces doc's section name with value, decoded strictly as
// a save body, or answers the field error at the path that did not decode.
func (s *Store[D]) decodeSection(doc *D, name string, value jsontext.Value) (fieldError, bool) {
	if k := value.Kind(); k == 'n' || k == 0 {
		return fieldError{Path: name, Code: fieldMalformed, Message: "the section's value is not a JSON value other than null"}, false
	}
	f := fieldAt(reflect.ValueOf(doc).Elem(), s.shape.members[name].index)
	f.SetZero()
	if err := json.Unmarshal(value, f.Addr().Interface(), bodyJSON); err != nil {
		if errors.Is(err, json.ErrUnknownName) {
			return fieldError{Path: errorPath(name, err), Code: "unknown", Message: "not a member of this section"}, false
		}
		return fieldError{Path: errorPath(name, err), Code: fieldMalformed, Message: "not a value this member takes"}, false
	}
	return fieldError{}, true
}

// errorPath answers the document path a decode error of section's value
// points at.
func errorPath(section string, err error) string {
	var ptr jsontext.Pointer
	if se, ok := errors.AsType[*json.SemanticError](err); ok {
		ptr = se.JSONPointer
	} else if se, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		ptr = se.JSONPointer
	}
	return pointerPath(section, ptr)
}

// pointerPath answers the document path of ptr, a pointer into section's
// value: members joined by dots and list indexes in brackets.
func pointerPath(section string, ptr jsontext.Pointer) string {
	var b strings.Builder
	b.WriteString(section)
	for tok := range ptr.Tokens() {
		if _, err := strconv.ParseUint(tok, 10, 0); err == nil {
			b.WriteString("[" + tok + "]")
		} else {
			b.WriteString("." + tok)
		}
	}
	return b.String()
}

// changedPaths answers, sorted, each leaf member of section whose value
// differs between prev and next: a list is one leaf, and a secret differs
// when its plaintext or its state does.
func (s *Store[D]) changedPaths(section string, prev, next *D) []string {
	pv, nv := reflect.ValueOf(prev).Elem(), reflect.ValueOf(next).Elem()
	var paths []string
	for path, m := range s.shape.members {
		if path != section && !strings.HasPrefix(path, section+".") {
			continue
		}
		if t := deref(m.typ); t.Kind() == reflect.Struct && t != secretType {
			continue
		}
		if differs(pv, nv, m.index) {
			paths = append(paths, path)
		}
	}
	slices.Sort(paths)
	return paths
}

// compareJSON writes a secret as its state and plaintext, for comparison in
// memory only.
var compareJSON = json.JoinOptions(
	json.WithMarshalers(json.MarshalToFunc(func(e *jsontext.Encoder, s Secret) error {
		switch s.state {
		case secretUnset:
			return e.WriteToken(jsontext.Null)
		case secretSet, secretEntered:
			return e.WriteToken(jsontext.String("plain:" + s.plain.Reveal()))
		}
		return e.WriteToken(jsontext.String("sealed:" + s.sealed))
	})),
	json.Deterministic(true),
)

// differs reports whether the members of prev and next at index differ; a
// member that does not encode differs.
func differs(prev, next reflect.Value, index []int) bool {
	p, perr := compareText(prev, index)
	n, nerr := compareText(next, index)
	return perr != nil || nerr != nil || !bytes.Equal(p, n)
}

// compareText answers the comparison encoding of the member of root at
// index, nil when a nil pointer is on the way.
func compareText(root reflect.Value, index []int) ([]byte, error) {
	v := root
	for _, i := range index {
		for v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return nil, nil
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return json.Marshal(v.Interface(), compareJSON)
}

// unreadablePaths answers the paths of doc's secrets that read unreadable.
func unreadablePaths[D any](doc *D) []string {
	var paths []string
	eachSecret(reflect.ValueOf(doc).Elem(), "", func(path string, s *Secret) {
		if s.state == secretUnreadable {
			paths = append(paths, path)
		}
	})
	return paths
}

func (r *row) clone() *row {
	c := *r
	c.Sections, c.Changed = maps.Clone(r.Sections), maps.Clone(r.Changed)
	c.Marks, c.Components = maps.Clone(r.Marks), maps.Clone(r.Components)
	if c.Marks == nil {
		c.Marks = map[string]string{}
	}
	if c.Components == nil {
		c.Components = map[string]Component{}
	}
	return &c
}
