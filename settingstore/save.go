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

// The bounds of one save.
const (
	maxDocument    = 1 << 20
	maxFieldErrors = 100
)

// The codes a refused write answers.
const (
	codeStale    = "stale_version"
	codeInvalid  = "settings_invalid"
	codeNotFound = "not_found"
)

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

// saveRequest is one section's save: its value replaces the section whole.
type saveRequest struct {
	Section    string
	Credential string
	Value      jsontext.Value
	IfMatch    tag
}

// save commits req in one transaction with its audit entry and answers the
// read at the committed revision; Current answers it before save returns.
// A refused save answers a *refusal and writes nothing.
func (s *Store[D]) save(ctx context.Context, req *saveRequest) (readAnswer, error) {
	sec := s.section(req.Section)
	if sec == nil {
		return readAnswer{}, &refusal{Code: codeNotFound}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var next *opened[D]
	err := s.c.live.Update(ctx, func(tx *bolttable.Tx) error {
		var err error
		next, err = s.commit(ctx, tx, sec, req)
		return err
	})
	if err != nil {
		return readAnswer{}, err
	}
	s.replace(next)
	return s.answer(next)
}

// commit writes req's section into the state the open file holds, which
// s.mu keeps from moving, and answers the state it committed.
func (s *Store[D]) commit(ctx context.Context, tx *bolttable.Tx, sec *sectionSpec[D], req *saveRequest) (*opened[D], error) {
	o := s.state.Load()
	doc := cloneDoc(&o.stored)
	if fe, ok := s.decodeSection(&doc, sec.name, req.Value); !ok {
		return nil, invalid([]fieldError{fe})
	}
	epoch := s.c.live.Epoch()
	if req.IfMatch != (tag{open: openToken(epoch), rev: o.row.Sections[sec.name]}) {
		return nil, &refusal{Code: codeStale}
	}
	if sec.validate != nil {
		prev := cloneDoc(&o.stored)
		if fes := sec.validate(ctx, &doc, &prev); len(fes) > 0 {
			return nil, invalid(fes)
		}
	}
	if _, err := s.c.sealEntered(&doc); err != nil {
		return nil, err
	}
	enc, err := json.Marshal(&doc, storedJSON)
	if err != nil {
		return nil, fmt.Errorf("encode the document: %w", err)
	}
	if len(enc) > maxDocument {
		return nil, invalid([]fieldError{{Path: "", Code: "range", Message: "the document is over 1 MiB encoded"}})
	}
	r := o.row.clone()
	r.Revision++
	r.Sections[sec.name]++
	r.Document = enc
	if err := s.writeRow(tx, r, &Entry{
		At: time.Now().UTC(), Credential: req.Credential, Op: "save", Section: sec.name,
		Paths: s.changedPaths(sec.name, &o.stored, &doc), Revision: r.Revision,
	}); err != nil {
		return nil, err
	}
	return s.build(epoch, r, doc, unreadablePaths(&doc)), nil
}

// writeRow writes r, and its audit entry e when set, in tx.
func (s *Store[D]) writeRow(tx *bolttable.Tx, r *row, e *Entry) error {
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
	return s.audit(tx, *e)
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
		return fieldError{Path: name, Code: "malformed", Message: "the section's value is not a JSON value other than null"}, false
	}
	f := fieldAt(reflect.ValueOf(doc).Elem(), s.shape.members[name].index)
	f.SetZero()
	if err := json.Unmarshal(value, f.Addr().Interface(), bodyJSON); err != nil {
		if errors.Is(err, json.ErrUnknownName) {
			return fieldError{Path: errorPath(name, err), Code: "unknown", Message: "not a member of this section"}, false
		}
		return fieldError{Path: errorPath(name, err), Code: "malformed", Message: "not a value this member takes"}, false
	}
	return fieldError{}, true
}

// errorPath answers the document path a decode error of section's value
// points at: members joined by dots and list indexes in brackets.
func errorPath(section string, err error) string {
	var ptr jsontext.Pointer
	if se, ok := errors.AsType[*json.SemanticError](err); ok {
		ptr = se.JSONPointer
	} else if se, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		ptr = se.JSONPointer
	}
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
	c.Sections, c.Marks = maps.Clone(r.Sections), maps.Clone(r.Marks)
	if c.Marks == nil {
		c.Marks = map[string]string{}
	}
	return &c
}
