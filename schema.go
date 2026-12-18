package bolttable

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// Schema is the set of declarations one file is opened with. Declarations
// are made from one goroutine before Open; Open seals the schema and every
// later declaration answers ErrMisuse. The first declaration refused before
// the seal is kept: every later declaration, Seal and Open answer its error.
// After sealing a Schema is immutable and backs any number of opens at
// once; per-open state lives on the DB.
type Schema struct {
	ids        map[string]string // every namespace and table ID, to the declaration holding it
	nsNames    map[string]bool
	prefixes   map[byte]*tableDef
	sealErr    error
	refused    error
	name       string
	namespaces []*Namespace
	tables     []*tableDef
	sealOnce   sync.Once
	sealed     atomic.Bool
}

// NewSchema returns an empty schema. name identifies the kind of file
// ("grelot", "manade") and is recorded in the file at creation; an open of
// a file recorded under another schema name answers ErrFormat. A
// declaration ID (a schema name, namespace ID or table ID) is 1 to 128
// bytes of lowercase ASCII letters, digits, '.', '-' and '_', starting with
// a letter, with no empty dot-separated segment; bolttable and every ID
// starting "bolttable." are the library's. Any other name answers
// ErrMisuse.
func NewSchema(name string) (*Schema, error) {
	if r := checkID(name); r != "" {
		return nil, fmt.Errorf("%w: schema name %q: %s", ErrMisuse, name, r)
	}
	return &Schema{
		name: name, ids: map[string]string{}, nsNames: map[string]bool{}, prefixes: map[byte]*tableDef{},
	}, nil
}

// NamespaceOptions configures a namespace.
type NamespaceOptions struct {
	// ID is the namespace's declaration ID (NewSchema gives the rules). It
	// never changes; the name may.
	ID string
	// Clearable declares the rows rebuildable or disposable: a format
	// change of a table clears its group and cascade closure. The default,
	// durable, refuses the open instead. Every table takes the namespace's
	// kind, which is stored and compared at every open.
	Clearable bool
}

// Namespace is a group of tables stored in one top-level bucket named by
// its ID.
type Namespace struct {
	schema     *Schema
	tableNames map[string]bool
	id         string
	name       string
	clearable  bool
}

// Namespace declares a namespace. name follows the ID character rules, is
// unique among the schema's namespaces and may change between builds with
// no data step. IDs are unique across the schema's namespaces and tables
// together. Any other declaration answers ErrMisuse, naming it and the
// rule.
func (s *Schema) Namespace(name string, o NamespaceOptions) (*Namespace, error) {
	if s == nil || s.ids == nil {
		return nil, fmt.Errorf("%w: namespace %q (ID %q): %s", ErrMisuse, name, o.ID, errNoSchema)
	}
	if s.refused != nil {
		return nil, s.refused
	}
	if r := s.checkNamespace(name, o.ID); r != "" {
		return nil, s.refuse(fmt.Errorf("%w: namespace %q (ID %q): %s", ErrMisuse, name, o.ID, r))
	}
	ns := &Namespace{schema: s, id: o.ID, name: name, clearable: o.Clearable, tableNames: map[string]bool{}}
	s.namespaces = append(s.namespaces, ns)
	s.nsNames[name] = true
	s.ids[o.ID] = fmt.Sprintf("namespace %q", name)
	return ns, nil
}

// refuse keeps err unless s is sealed, and answers it. Every declaration
// answers s.refused before its own checks, so err is the first refusal.
func (s *Schema) refuse(err error) error {
	if !s.sealed.Load() {
		s.refused = err
	}
	return err
}

// declined answers err, a refused declaration of d's schema, through the
// schema: its first refusal, else err, which it keeps. A nil d reaches no
// schema.
func declined(d *tableDef, err error) error {
	switch {
	case d == nil:
		return err
	case d.ns.schema.refused != nil:
		return d.ns.schema.refused
	}
	return d.ns.schema.refuse(err)
}

func (s *Schema) checkNamespace(name, id string) string {
	switch {
	case s.sealed.Load():
		return errSealed
	case !validID(name):
		return "a name " + idChars
	case s.nsNames[name]:
		return "the name is taken by another namespace"
	}
	if r := checkID(id); r != "" {
		return r
	}
	return s.idTaken(id)
}

const (
	errNoSchema = "the schema is nil or was not made by NewSchema"
	errSealed   = "the schema is sealed"
	idChars     = "is 1 to 128 bytes of lowercase ASCII letters, digits, '.', '-' and '_', starting with a letter, with no empty dot-separated segment"
)

// checkID answers the rule a declaration ID breaks, or "".
func checkID(id string) string {
	switch {
	case !validID(id):
		return "an ID " + idChars
	case id == "bolttable" || strings.HasPrefix(id, libraryPrefix):
		return "the ID bolttable and every ID starting \"bolttable.\" are the library's"
	}
	return ""
}

func validID(id string) bool {
	if id == "" || len(id) > maxFormat || id[0] < 'a' || id[0] > 'z' || strings.IndexFunc(id, notFormatChar) >= 0 {
		return false
	}
	return !slices.Contains(strings.Split(id, "."), "")
}

func (s *Schema) idTaken(id string) string {
	if holder, ok := s.ids[id]; ok {
		return "the ID is taken by " + holder
	}
	return ""
}

// TableInfo describes one declared table of a schema.
type TableInfo struct {
	ID         string // its declaration ID
	Name       string
	Namespace  string // the namespace ID
	ClearGroup string // empty when the table is its own group
	Prefix     byte
	Silent     bool
	Clearable  bool // the namespace's kind
	Sealed     bool // TableOptions.Sealed
}

// Tables answers every declared table of s in declaration order. Called
// before Seal it answers the declarations so far and must run on the
// declaring goroutine; after Seal the list is final and safe for
// concurrent use.
func (s *Schema) Tables() []TableInfo {
	out := make([]TableInfo, len(s.tables))
	for i, d := range s.tables {
		out[i] = d.info()
	}
	return out
}

// Table answers t's description and true when t is declared in s, and
// false for a table of another schema, under Tables' rules.
func (s *Schema) Table(t TableRef) (TableInfo, bool) {
	if t == nil {
		return TableInfo{}, false
	}
	d := t.table()
	if d == nil || d.ns.schema != s {
		return TableInfo{}, false
	}
	return d.info(), true
}

// Seal runs Open's sealing checks once and seals s, so a later declaration
// answers ErrMisuse. It answers s's first refused declaration, else
// ErrMisuse naming each rule the declarations break together (clear
// groups, cascades, removals, blob tables) or a Schema not made by
// NewSchema. A later call answers the first call's result. Open calls it,
// so a schema sealed early opens as one Open seals.
func (s *Schema) Seal() error {
	s.sealOnce.Do(func() {
		s.sealed.Store(true)
		switch {
		case s.ids == nil:
			s.sealErr = fmt.Errorf("%w: %s", ErrMisuse, errNoSchema)
			return
		case s.refused != nil:
			s.sealErr = s.refused
			return
		}
		var refusals []string
		for _, d := range s.tables {
			refusals = append(refusals, d.repeatedRemovals()...)
			switch {
			case d.clearGroup == "":
			case checkID(d.clearGroup) != "":
				refusals = append(refusals, fmt.Sprintf("table %q: ClearGroup %q: a group name follows the declaration ID rules", d.id, d.clearGroup))
			case !d.ns.clearable:
				refusals = append(refusals, fmt.Sprintf("table %q: ClearGroup %q: a group holds only tables of clearable namespaces", d.id, d.clearGroup))
			}
		}
		refusals = append(refusals, s.cascadeRefusals()...)
		refusals = append(refusals, s.headerOnlyRefusals()...)
		if len(refusals) > 0 {
			s.sealErr = fmt.Errorf("%w: schema %q does not seal: %s", ErrMisuse, s.name, strings.Join(refusals, "; "))
		}
	})
	return s.sealErr
}

// Must returns v, panicking with err when err is not nil; for
// package-level declarations.
func Must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
