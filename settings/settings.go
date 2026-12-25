// Package settings keeps an app's settings in its store file, as typed Go
// values cut into sections.
//
// A section is a struct. Its fields carry everything that is known about them:
// json gives the name, min and max the limits (of a number, or the length of a
// text, list or map), a type with a Values method the allowed words, form what
// a page shows ("address", "seconds", "minutes", "days"; it checks nothing), restart:"true" that a
// change works only after a restart, and for:"url" on a Secret the fields that
// say where it is sent. A field added later has the section's default until
// somebody saves another value. A field that goes or changes its kind needs
// the next form and a Step.
package settings

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// kept is how many history entries stay.
const kept = 200

// ErrStale refuses a save of a section somebody else saved meanwhile. Nothing
// was written; read again.
var ErrStale = errors.New("settings: the section was saved meanwhile")

// Fault is one field that was refused, and why.
//
// It has the form of a field in the refusals of package api.
type Fault struct {
	Path    string   `json:"path"`
	Code    string   `json:"code"` // out_of_range, not_allowed, repeated, fixed, secret_needed, or one of the app's own
	Min     *int64   `json:"min,omitempty"`
	Max     *int64   `json:"max,omitempty"`
	Allowed []string `json:"allowed,omitempty"`
}

// Faults refuses a value, with every faulty field.
type Faults []Fault //nolint:errname // the name an app reads

func (f Faults) Error() string {
	var s strings.Builder
	s.WriteString("settings: refused:")
	for _, one := range f {
		s.WriteString(" " + one.Path + " " + one.Code + one.allowed() + ";")
	}
	return s.String()[:len(s.String())-1]
}

// allowed says what would have been right, for a program without a page.
func (f Fault) allowed() string {
	switch {
	case f.Min != nil && f.Max != nil:
		return fmt.Sprintf(" (%d to %d)", *f.Min, *f.Max)
	case f.Min != nil:
		return fmt.Sprintf(" (at least %d)", *f.Min)
	case f.Max != nil:
		return fmt.Sprintf(" (at most %d)", *f.Max)
	case len(f.Allowed) > 0:
		return " (" + strings.Join(f.Allowed, ", ") + ")"
	}
	return ""
}

// Settings is the sections of one store file and their history.
type Settings struct {
	ns       *bolttable.Namespace
	history  *bolttable.Table[uint64, SettingsEntry]
	prefix   string
	sections []section
}

// section is a Section of any type.
type section interface {
	name() string
	form() int
	export(r *bolttable.ReadTx) (json.RawMessage, error)
	load(ctx context.Context, db *bolttable.DB, form int, raw json.RawMessage) (ready, error)
	ref() bolttable.TableRef
	again(ctx context.Context, db *bolttable.DB, r *bolttable.ReadTx) (one ready, found bool, err error)
	About() SettingsSection
}

// ready is a checked value on its way into the store.
type ready struct {
	write   func(tx *bolttable.Tx, by string) error
	diff    []SettingsChange
	missing []string
	faults  Faults
}

// New declares the settings in ns, which must keep its records. Their tables
// are named by prefix, which starts with ns's ID's first part, such as
// "app.settings": that of a section has the ID prefix.section in every version,
// so StoreContents tells whether a copy holds a section somebody saved. The
// history is prefix.history.
func New(ns *bolttable.Namespace, prefix string) (*Settings, error) {
	h, err := bolttable.DefineTable(ns, "settings-history", bolttable.Uint64Key{}, bolttable.JSON[SettingsEntry](), bolttable.TableOptions{ID: prefix + ".history"})
	return &Settings{ns: ns, history: h, prefix: prefix}, err
}

// Options describes a section of values T.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type Options[T any] struct {
	About   string // one sentence
	Read    string // the permission to read it
	Edit    string // the permission to change it
	Default T
	// Form is the number of T's form, 1 when 0. A removed or changed field
	// needs the next one and a Step.
	Form int
	// Check looks at a value whose limits hold, before the save and outside of
	// it, so it may ask another server. old is what is stored. May be nil.
	Check func(ctx context.Context, old, next *T) []Fault
	// Try runs after Check in a try of the section and never in a save: for what a
	// person wants to see when they press "try", and nobody at each save, such as
	// a message to a channel. old lets it leave out what did not change. Its
	// faults are answered like those of Check. May be nil.
	Try func(ctx context.Context, old, next *T) []Fault
	// Within runs inside the save, under Save's context, for a rule over other
	// tables of the file or a line in a log of the app's own; its error refuses
	// the save. May be nil.
	Within func(ctx context.Context, tx *bolttable.Tx, old, next *T) error
	// Saved hears of a save once it is on the disk. May be nil.
	Saved func(ctx context.Context, old, next *T)
	// Fix sets what the environment fixes and answers those fields' paths.
	// They are shown and cannot be changed. May be nil.
	Fix func(v *T) []string
}

// record is a section as it is stored.
type record[T any] struct {
	Value T         `json:"value"`
	Tag   string    `json:"tag"`
	At    time.Time `json:"at"`
	By    string    `json:"by"`
}

// Section is one section of settings.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type Section[T any] struct {
	all   *Settings
	table *bolttable.Table[string, record[T]]
	steps map[int]func(json.RawMessage) (json.RawMessage, error)
	id    string
	o     Options[T]
}

// Define declares the section name.
func Define[T any](s *Settings, name string, o Options[T]) (*Section[T], error) {
	o.Form = cmp.Or(o.Form, 1)
	if err := declared[T](); err != nil {
		return nil, fmt.Errorf("settings: section %s: %w", name, err)
	}
	if f := limits(&o.Default); len(f) > 0 {
		return nil, fmt.Errorf("settings: section %s: its default: %w", name, f)
	}
	t, err := bolttable.DefineTable(s.ns, "settings-"+name, bolttable.StringKey{}, newCodec(o.Default, false), bolttable.TableOptions{ID: s.prefix + "." + name, Form: o.Form})
	if err != nil {
		return nil, err
	}
	sec := &Section[T]{all: s, table: t, id: name, o: o, steps: map[int]func(json.RawMessage) (json.RawMessage, error){}}
	s.sections = append(s.sections, sec)
	return sec, nil
}

// Step says how a value Old of form from becomes one of the next form.
// oldDefault is the section's default of that time.
func Step[Old, New, T any](sec *Section[T], from int, oldDefault Old, fn func(Old) (New, error)) error {
	var zero New
	next := newCodec(zero, false)
	old := newCodec(oldDefault, true)
	sec.steps[from] = func(raw json.RawMessage) (json.RawMessage, error) {
		var v record[Old]
		if err := old.Decode(raw, &v); err != nil {
			return nil, err
		}
		n, err := fn(v.Value)
		if err != nil {
			return nil, err
		}
		return next.Append(nil, &record[New]{Value: n})
	}
	return bolttable.DefineStep(sec.table, from, bolttable.StringKey{}, old, func(k string, v *record[Old]) (string, *record[New], error) {
		n, err := fn(v.Value)
		return k, &record[New]{Value: n, Tag: v.Tag, At: v.At, By: v.By}, err
	})
}

// Current is a section as it stands, with its secrets.
type Current[T any] struct {
	Value T
	Tag   string // of this content: it stays over a restart; "default" until somebody saves
	At    time.Time
	By    string   // empty until somebody saves
	Fixed []string // the paths of the fields the environment fixes
}

// Shown is the value without its secrets' texts, for an answer.
func (c *Current[T]) Shown() T { return masked(c.Value) }

const (
	key     = "current"
	unsaved = "default" // the Tag of a section nobody has saved
)

// In reads the section in r.
func (s *Section[T]) In(r *bolttable.ReadTx) (Current[T], error) {
	v, found, err := s.table.Get(r, key)
	if err != nil {
		return Current[T]{}, err
	}
	c := Current[T]{Value: v.Value, Tag: v.Tag, At: v.At, By: v.By}
	if !found {
		c = Current[T]{Value: clone(s.o.Default), Tag: unsaved}
	}
	filled(&c.Value)
	if s.o.Fix != nil {
		c.Fixed = s.o.Fix(&c.Value)
	}
	return c, nil
}

// Read reads the section.
func (s *Section[T]) Read(ctx context.Context, db *bolttable.DB) (c Current[T], err error) {
	err = db.View(ctx, func(r *bolttable.ReadTx) error { c, err = s.In(r); return err })
	return c, err
}

// Save is a save of a section, or a try of one.
type Save struct {
	By string // who saves, for the history
	// Tag is the Current.Tag the caller read; another one now stored refuses
	// the save as ErrStale. "" saves over whatever is there.
	Tag string
	// KeepSecrets lets a stored secret go to a changed address: for who may
	// see to that. Without it such a secret must be sent again.
	KeepSecrets bool
}

// Try checks next as Save does, runs Options.Try, and answers next with the
// stored secrets filled in, without a write: for "test this connection".
func (s *Section[T]) Try(ctx context.Context, db *bolttable.DB, save Save, next T) (T, error) {
	old, err := s.Read(ctx, db)
	if err != nil {
		return next, err
	}
	p := pass{keep: save.KeepSecrets}
	next, err = s.checked(ctx, &p, &old, next)
	if err != nil || s.o.Try == nil {
		return next, err
	}
	if f := Faults(s.o.Try(ctx, &old.Value, &next)); len(f) > 0 {
		return next, f
	}
	return next, nil
}

func (s *Section[T]) checked(ctx context.Context, p *pass, old *Current[T], next T) (T, error) {
	next = clone(next)
	filled(&next)
	p.merge(&old.Value, &next)
	p.fixed(&old.Value, &next, old.Fixed)
	p.faults = append(p.faults, limits(&next)...)
	if len(p.faults) == 0 && s.o.Check != nil {
		p.faults = s.o.Check(ctx, &old.Value, &next)
	}
	if len(p.faults) > 0 {
		return next, p.faults
	}
	return next, nil
}

// Save checks next whole and writes it as one save with its history entry. A
// secret left out stays; Secret says how one is set or cleared. A save without
// a change writes nothing, but for the first one: a section somebody saved as it
// was by default says so, without a history entry. A refusal is
// Faults, ErrStale or the error of Within, and nothing is written.
func (s *Section[T]) Save(ctx context.Context, db *bolttable.DB, save Save, next T) (Current[T], error) {
	old, err := s.Read(ctx, db)
	if err != nil {
		return old, err
	}
	if save.Tag != "" && save.Tag != old.Tag {
		return old, ErrStale
	}
	p := pass{keep: save.KeepSecrets}
	if next, err = s.checked(ctx, &p, &old, next); err != nil {
		return old, err
	}
	err = db.Update(ctx, func(tx *bolttable.Tx) error { return s.put(ctx, tx, &old, next, nil, save.By) })
	if err != nil {
		return old, err
	}
	return s.Read(ctx, db)
}

// Rewrite changes the stored section inside tx without a check, a history
// entry or a new tag: for Options.Restored of the store, and for an app that
// seals a secret itself and changes its key. fn is not called when only the
// default stands.
func (s *Section[T]) Rewrite(tx *bolttable.Tx, fn func(v *T) error) error {
	r, found, err := s.table.Get(tx.Read(), key)
	if err != nil || !found {
		return err
	}
	if err := fn(&r.Value); err != nil {
		return err
	}
	return s.table.Put(tx, key, &r)
}

// put writes next when the section is still old and next differs from it. as is
// next without what the environment fixes, nil when it is to be told from the
// store.
func (s *Section[T]) put(ctx context.Context, tx *bolttable.Tx, old *Current[T], next T, as *T, by string) error {
	now, err := s.In(tx.Read())
	if err != nil {
		return err
	}
	if now.Tag != old.Tag {
		return ErrStale
	}
	diff := changes(&old.Value, &next)
	if len(diff) == 0 && now.Tag != unsaved {
		return nil // the first save counts also when it is the default: somebody has decided
	}
	if s.o.Within != nil {
		if fail := s.o.Within(ctx, tx, &old.Value, &next); fail != nil {
			return fail
		}
	}
	at := time.Now().UTC().Truncate(time.Millisecond)
	if as == nil {
		stored, err := s.stored(tx.Read(), next, old.Fixed)
		if err != nil {
			return err
		}
		as = &stored
	}
	if err := s.table.Put(tx, key, &record[T]{Value: *as, Tag: rand.Text()[:12], At: at, By: by}); err != nil {
		return err
	}
	if len(diff) > 0 {
		if err := s.all.note(tx, SettingsEntry{At: at, By: by, Section: s.id, Changes: diff}); err != nil {
			return err
		}
	}
	if s.o.Saved == nil {
		return nil
	}
	was := old.Value
	return tx.AfterCommit(func(ctx context.Context) { s.o.Saved(ctx, &was, &next) })
}

// stored is next as it is written: a field the environment fixes keeps the
// value a person gave it, which counts again when the environment lets go.
func (s *Section[T]) stored(r *bolttable.ReadTx, next T, fixed []string) (T, error) {
	if len(fixed) == 0 {
		return next, nil
	}
	was, found, err := s.table.Get(r, key)
	if err != nil {
		return next, err
	}
	if !found {
		was.Value = clone(s.o.Default)
	}
	next = clone(next)
	keepAt("", reflect.ValueOf(&was.Value).Elem(), reflect.ValueOf(&next).Elem(), fixed)
	return next, nil
}

// keepAt sets the fields of next that paths name to those of was.
func keepAt(path string, was, next reflect.Value, paths []string) {
	for _, m := range members(next.Type()) {
		at := below(path, m.name)
		switch from, to := was.FieldByIndex(m.Index), next.FieldByIndex(m.Index); {
		case slices.Contains(paths, at):
			to.Set(from)
		case to.Kind() == reflect.Struct && to.Type() != secretType:
			keepAt(at, from, to, paths)
		}
	}
}

// SettingsEntry is one save of settings in the history.
type SettingsEntry struct { //nolint:revive // the page code made from these types has all names in one space
	At      time.Time        `json:"at"`
	By      string           `json:"by"` // who saved
	Section string           `json:"section"`
	Changes []SettingsChange `json:"changes"`
}

// SettingsChange is one changed field. Of a secret it says only that it changed.
type SettingsChange struct { //nolint:revive // the page code made from these types has all names in one space
	Path   string          `json:"path"`
	Old    json.RawMessage `json:"old,omitempty"` // left out for something new
	New    json.RawMessage `json:"new,omitempty"` // left out for something removed
	Secret bool            `json:"secret,omitempty"`
}

func (s *Settings) note(tx *bolttable.Tx, e SettingsEntry) error { //nolint:gocritic // hugeParam: a copy a call is cheap beside the reading
	id, err := s.history.NextID(tx)
	if err != nil {
		return err
	}
	if fail := s.history.Put(tx, id, &e); fail != nil {
		return fail
	}
	_, err = s.history.KeepNewest(tx, kept)
	return err
}

// History answers the last 200 saves, the newest first.
func (s *Settings) History(ctx context.Context, db *bolttable.DB) (out []SettingsEntry, err error) {
	out = []SettingsEntry{}
	err = db.View(ctx, func(r *bolttable.ReadTx) error {
		return s.history.Scan(r, bolttable.Range{Reverse: true}, func(_ uint64, e *SettingsEntry) (bool, error) {
			out = append(out, *e)
			return true, nil
		})
	})
	return out, err
}

// SettingsFile is an export of all settings, without the texts of the secrets.
//
// Settings is the prefix New was given.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type SettingsFile struct { //nolint:revive // the page code made from these types has all names in one space
	Settings string                     `json:"settings"` // which app's settings they are; an import refuses another app's
	Made     time.Time                  `json:"made"`
	Sections map[string]SettingsContent `json:"sections"`
}

// SettingsContent is one section of an export. A secret that is set reads
// {"set":true}; add "value" to it by hand to bring it along.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type SettingsContent struct { //nolint:revive // the page code made from these types has all names in one space
	Form  int             `json:"form"` // the number of the value's form; an older one is converted
	Value json.RawMessage `json:"value"`
}

// Export answers all sections, for a file a person can read.
func (s *Settings) Export(ctx context.Context, db *bolttable.DB) (SettingsFile, error) {
	f := SettingsFile{Settings: s.prefix, Made: time.Now().UTC().Truncate(time.Second), Sections: map[string]SettingsContent{}}
	err := db.View(ctx, func(r *bolttable.ReadTx) error {
		for _, sec := range s.sections {
			raw, err := sec.export(r)
			if err != nil {
				return err
			}
			f.Sections[sec.name()] = SettingsContent{Form: sec.form(), Value: raw}
		}
		return nil
	})
	return f, err
}

// SettingsImport is what an import changes, or would change.
type SettingsImport struct { //nolint:revive // the page code made from these types has all names in one space
	Changes []SettingsChange `json:"changes"`         // each path begins with the name of its section
	Missing []string         `json:"missing_secrets"` // secrets that have to be entered afterwards
}

// Import brings in f, an export of this or an earlier version, as one save:
// all or nothing. A section f leaves out stays. With dry it only answers what
// it would change. A secret that is only marked as set stays when the store
// has it for the same address, and is Missing else.
func (s *Settings) Import(ctx context.Context, db *bolttable.DB, by string, f SettingsFile, dry bool) (SettingsImport, error) {
	out := SettingsImport{Changes: []SettingsChange{}, Missing: []string{}}
	if f.Settings != s.prefix {
		return out, fmt.Errorf("settings: the file is an export of %q, not of %q", f.Settings, s.prefix)
	}
	for name := range f.Sections {
		if !slices.ContainsFunc(s.sections, func(sec section) bool { return sec.name() == name }) {
			return out, fmt.Errorf("settings: the file has a section %q this version does not know", name)
		}
	}
	all := map[string]ready{}
	for _, sec := range s.sections {
		c, ok := f.Sections[sec.name()]
		if !ok {
			continue
		}
		one, err := sec.load(ctx, db, c.Form, c.Value)
		if err != nil {
			return out, fmt.Errorf("settings: section %s: %w", sec.name(), err)
		}
		all[sec.name()] = one
	}
	return s.bring(ctx, db, by, all, dry)
}

// FromCopy brings back the settings alone from the copy of the store at path,
// a file of bolttable.DB.CopyTo or of a copies.Set, while the app runs: every
// section the copy has a record of is as it was then, its secrets too, in one
// save, and everything else in the store stays. A section the copy has none of
// stays, and one this version no longer has is left out. As with a whole restore
// the values are not checked anew, but Within can refuse. With dry it only
// answers what it would change.
func (s *Settings) FromCopy(ctx context.Context, db *bolttable.DB, by, path string, dry bool) (SettingsImport, error) {
	tables := make([]bolttable.TableRef, len(s.sections))
	for i, sec := range s.sections {
		tables[i] = sec.ref()
	}
	all := map[string]ready{}
	err := db.ReadCopy(ctx, path, tables, func(r *bolttable.ReadTx) error {
		for _, sec := range s.sections {
			one, found, err := sec.again(ctx, db, r)
			if err != nil {
				return fmt.Errorf("settings: section %s: %w", sec.name(), err)
			}
			if found {
				all[sec.name()] = one
			}
		}
		return nil
	})
	if err != nil {
		return SettingsImport{Changes: []SettingsChange{}, Missing: []string{}}, err
	}
	return s.bring(ctx, db, by, all, dry)
}

// bring writes the values in all, by their sections, as one save.
func (s *Settings) bring(ctx context.Context, db *bolttable.DB, by string, all map[string]ready, dry bool) (SettingsImport, error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	out := SettingsImport{Changes: []SettingsChange{}, Missing: []string{}}
	var faults Faults
	for _, sec := range s.sections {
		one := all[sec.name()]
		for _, x := range one.faults {
			x.Path = sec.name() + "." + x.Path
			faults = append(faults, x)
		}
		for _, d := range one.diff {
			d.Path = sec.name() + "." + d.Path
			out.Changes = append(out.Changes, d)
		}
		for _, m := range one.missing {
			out.Missing = append(out.Missing, sec.name()+"."+m)
		}
	}
	if len(faults) > 0 {
		return out, faults
	}
	if dry || len(all) == 0 {
		return out, nil
	}
	return out, db.Update(ctx, func(tx *bolttable.Tx) error {
		for _, sec := range s.sections {
			if one, ok := all[sec.name()]; ok {
				if err := one.write(tx, by); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *Section[T]) name() string { return s.id }
func (s *Section[T]) form() int    { return s.o.Form }

func (s *Section[T]) ref() bolttable.TableRef { return s.table }

func (s *Section[T]) export(r *bolttable.ReadTx) (json.RawMessage, error) {
	c, err := s.In(r)
	if err != nil {
		return nil, err
	}
	return json.Marshal(c.Shown())
}

func (s *Section[T]) load(ctx context.Context, db *bolttable.DB, form int, raw json.RawMessage) (ready, error) {
	if form < 1 || form > s.o.Form {
		return ready{}, fmt.Errorf("it is in form %d, this version knows up to %d", form, s.o.Form)
	}
	whole, err := json.Marshal(map[string]json.RawMessage{"value": raw})
	for ; err == nil && form < s.o.Form; form++ {
		step := s.steps[form]
		if step == nil {
			return ready{}, fmt.Errorf("there is no step from form %d", form)
		}
		whole, err = step(whole)
	}
	var v record[T]
	if err == nil {
		err = newCodec(s.o.Default, true).Decode(whole, &v)
	}
	if err != nil {
		return ready{}, err
	}
	old, err := s.Read(ctx, db)
	if err != nil {
		return ready{}, err
	}
	p := pass{importing: true}
	next, err := s.checked(ctx, &p, &old, v.Value)
	if f, ok := errors.AsType[Faults](err); ok {
		return ready{faults: f}, nil
	}
	return ready{
		diff: changes(&old.Value, &next), missing: p.missing,
		write: func(tx *bolttable.Tx, by string) error { return s.put(ctx, tx, &old, next, nil, by) },
	}, err
}

// again is the section's record in r, a copy's, on its way back.
func (s *Section[T]) again(ctx context.Context, db *bolttable.DB, r *bolttable.ReadTx) (one ready, found bool, err error) {
	v, found, err := s.table.Get(r, key)
	if err != nil || !found {
		return ready{}, false, err
	}
	old, err := s.Read(ctx, db)
	if err != nil {
		return ready{}, false, err
	}
	filled(&v.Value)
	next := clone(v.Value)
	if s.o.Fix != nil {
		s.o.Fix(&next)
	}
	return ready{
		diff:  changes(&old.Value, &next),
		write: func(tx *bolttable.Tx, by string) error { return s.put(ctx, tx, &old, next, &v.Value, by) },
	}, true, nil
}
