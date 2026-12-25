package bolttable

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"go.etcd.io/bbolt"
)

// tableForm is what a file says about one of its tables, stored as JSON so
// a person or a program can read it without this library: the form of the
// records, and every rule the build that wrote them kept.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type tableForm struct {
	Group     string            `json:"group"` // the namespace's ID
	GroupName string            `json:"group_name"`
	Name      string            `json:"name"`
	Form      int               `json:"form"`
	Refetch   bool              `json:"refetch"` // the group can be emptied
	Key       string            `json:"key"`     // the key codec
	Value     string            `json:"value"`   // the value codec
	Fields    map[string]string `json:"fields"`  // each member's path to its kind
	Unique    map[string]string `json:"unique,omitempty"`
	Lists     map[string]string `json:"lists,omitempty"`
	Counters  map[string]string `json:"counters,omitempty"`
	Cascades  map[string]string `json:"cascades,omitempty"` // each name to its child table
}

func (d *tableDef) tableForm() *tableForm {
	f := &tableForm{
		Group: d.ns.id, GroupName: d.ns.name, Name: d.name, Form: d.form, Refetch: d.ns.clearable,
		Key: d.keyFormat, Value: d.valueFormat,
		Fields: d.desc.fields(), Unique: map[string]string{}, Lists: map[string]string{}, Counters: map[string]string{}, Cascades: map[string]string{},
	}
	for _, ix := range d.indexes {
		if ix.unique {
			f.Unique[ix.name] = ix.revision
		} else {
			f.Lists[ix.name] = ix.revision
		}
	}
	for _, c := range d.counters {
		f.Counters[c.name] = c.revision
	}
	for _, cs := range d.cascades {
		f.Cascades[cs.name] = cs.child.id
	}
	return f
}

// fields is d's members as a table's description lists them.
func (d Descriptor) fields() map[string]string {
	f := map[string]string{}
	for path, kind := range d.members {
		f[cmp.Or(path, "(record)")] = kind
	}
	return f
}

func (f *tableForm) encode() []byte {
	b, _ := json.Marshal(f) // strings, numbers and maps of strings
	return b
}

// unlike answers why records stored under f are not what d reads and
// writes in the same form, or "" when they are. A field, a list or a
// counter more is no difference.
func (f *tableForm) unlike(now *tableForm) string {
	switch {
	case f.Key != now.Key:
		return fmt.Sprintf("its keys are stored as %s, this build has %s", f.Key, now.Key)
	case f.Value != now.Value:
		return fmt.Sprintf("its records are stored as %s, this build has %s", f.Value, now.Value)
	}
	for _, path := range slices.Sorted(maps.Keys(f.Fields)) {
		kind, ok := now.Fields[path]
		if !ok {
			return fmt.Sprintf("field %s is stored and this build has none", path)
		}
		if kind != f.Fields[path] {
			return fmt.Sprintf("field %s is stored as %s, this build has %s", path, f.Fields[path], kind)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Unique)) {
		if _, ok := now.Unique[name]; !ok {
			return fmt.Sprintf("the file keeps unique list %q and this build does not", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Cascades)) {
		if now.Cascades[name] != f.Cascades[name] {
			return fmt.Sprintf("the file deletes records of table %s with it (%q) and this build does not", f.Cascades[name], name)
		}
	}
	return ""
}

// plan is what an open does to the file before it serves it: nothing, or a
// second file with the tables described as forms says.
type plan struct {
	forms    map[string][]byte         // every table's description by its ID, the unknown ones as stored
	converts map[*tableDef][]*formStep // the steps each converted table runs through
	emptied  map[*Namespace]string     // the groups written empty, each with the reason
	refetch  map[*Namespace]bool       // the groups the file and this build both call refetchable
	only     map[*tableDef]bool        // the tables whose records are wanted, nil for all
	changed  bool                      // the file is of another program version: its description differs from this one's
}

// compare decides from the tables stored in tx what an open under s does.
// It writes nothing. A table in a form this build does not know, one an
// older form of which has no step, and one whose records differ in the same
// form refuse the open, but for a group that can be fetched again, which is
// emptied.
func compare(stored map[string]*tableForm, raw map[string][]byte, s *Schema) (*plan, error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	p := &plan{forms: maps.Clone(raw), converts: map[*tableDef][]*formStep{}, emptied: map[*Namespace]string{}, refetch: map[*Namespace]bool{}}
	for _, ns := range s.namespaces {
		p.refetch[ns] = ns.clearable
	}
	for _, d := range s.tables {
		if f := stored[d.id]; f != nil && !f.Refetch {
			p.refetch[d.ns] = false
		}
	}
	for _, d := range s.tables {
		now := d.tableForm()
		p.forms[d.id] = now.encode()
		if !bytes.Equal(p.forms[d.id], raw[d.id]) {
			p.changed = true
		}
		f := stored[d.id]
		if f == nil {
			continue
		}
		if f.Group != d.ns.id {
			return nil, fmt.Errorf("%w: table %s is stored in group %s and declared in %s", ErrUpgradeBlocked, d.id, f.Group, d.ns.id)
		}
		if f.Form > d.form {
			return nil, fmt.Errorf("%w: table %s is stored in form %d, this build knows it up to form %d; use the newer build, or go back to the file from before its update",
				ErrNewerBuild, d.qualified(), f.Form, d.form)
		}
		var why string
		if f.Form < d.form {
			steps, missing := d.chain(f.Form)
			if missing == 0 {
				p.converts[d] = steps
				continue
			}
			why = fmt.Sprintf("it is stored in form %d and this build declares no step from form %d to %d", f.Form, missing, missing+1)
		} else if why = f.unlike(now); why != "" {
			why += "; if this build changed it, raise the table's Form and declare the step, else a newer build wrote the file"
		}
		switch {
		case why == "":
		case p.refetch[d.ns]:
			p.emptied[d.ns] = cmp.Or(p.emptied[d.ns], fmt.Sprintf("table %s: %s", d.id, why))
		default:
			return nil, fmt.Errorf("%w: table %s: %s", ErrUpgradeBlocked, d.qualified(), why)
		}
	}
	return p, nil
}

// storedForms reads the description of every table of the file, decoded and
// as stored. It requires each to have its bucket and each bucket its
// description, so no table is taken for a new one, or left, unseen.
func storedForms(tx *bbolt.Tx, s *Schema) (forms map[string]*tableForm, raw map[string][]byte, err error) { //nolint:gocognit // one pass whose steps stand in the order they happen
	corrupt := func(id string) error {
		return s.descriptionFault(id)
	}
	tb := tx.Bucket(libraryBucket).Bucket(tablesBucket)
	if tb == nil {
		return nil, nil, corrupt("")
	}
	forms, raw = map[string]*tableForm{}, map[string][]byte{}
	c := tb.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		id := string(k)
		f := &tableForm{}
		b, err := unsealed(libraryName, k, v)
		if err != nil {
			return nil, nil, corrupt(id)
		}
		if err := decodeWhole(b, f); err != nil {
			return nil, nil, fmt.Errorf("%w: table %s is described in words this build does not know", ErrNewerBuild, id)
		}
		if f.Group == "" || f.Form < 1 || tx.Bucket([]byte(f.Group)) == nil || tx.Bucket([]byte(f.Group)).Bucket(k) == nil {
			return nil, nil, corrupt(id)
		}
		forms[id], raw[id] = f, bytes.Clone(b)
	}
	c = tx.Cursor()
	for ns, _ := c.First(); ns != nil; ns, _ = c.Next() {
		if bytes.Equal(ns, libraryBucket) {
			continue
		}
		in := tx.Bucket(ns).Cursor()
		for id, _ := in.First(); id != nil; id, _ = in.Next() {
			if f := forms[string(id)]; f == nil || f.Group != string(ns) {
				return nil, nil, corrupt(string(id))
			}
		}
	}
	return forms, raw, nil
}

// toFill answers the groups an update emptied that the app has not reported
// filled, sorted.
func toFill(tx *bbolt.Tx) []string {
	b := tx.Bucket(libraryBucket).Bucket(toFillBucket)
	if b == nil {
		return nil
	}
	var out []string
	c := b.Cursor()
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		out = append(out, string(k))
	}
	return out
}

// Filled reports that the app has fetched the records of ns again after an
// update emptied it, so Report.ToFill stops naming it. It is written with
// the transaction.
func (tx *Tx) Filled(ns *Namespace) error {
	return tx.mutate(func() error {
		if ns == nil || ns.schema != tx.read.schema {
			return fmt.Errorf("%w: Filled of a namespace of another schema", ErrMisuse)
		}
		b := tx.read.tx.Bucket(libraryBucket).Bucket(toFillBucket)
		if b == nil || b.Get([]byte(ns.id)) == nil {
			return nil
		}
		tx.phys.writes++
		if err := b.Delete([]byte(ns.id)); err != nil {
			return engineFault("delete a fill record", err)
		}
		return nil
	})
}
