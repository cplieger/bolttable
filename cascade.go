package bolttable

import (
	"bytes"
	"fmt"
	"slices"

	"go.etcd.io/bbolt"
)

// cascadeDef is a cascade's declaration, shared by every open of its
// schema: deleting a parent row deletes the child rows it names, in the same
// transaction.
type cascadeDef struct {
	parent, child *tableDef
	via           *indexDef // the child index a via cascade reads; nil for a prefix cascade
	prefix        func(pk any) []byte
	name          string
}

func (cs *cascadeDef) qualified() string { return qualified(cs.parent.ns.name, cs.name) }

// DefineCascadePrefix declares that deleting a parent row deletes every
// child row whose key starts with prefix(parent key). name follows the ID
// character rules and is unique among the cascades of the parent's
// namespace. It answers ErrMisuse, naming the cascade and the rule, for a
// nil table or prefix, tables of two schemas, or a sealed schema.
func DefineCascadePrefix[PK, PV any](parent *Table[PK, PV], child TableRef, name string, prefix func(PK) []byte) error {
	var c *tableDef
	if child != nil {
		c = child.table()
	}
	return defineCascade(parent.table(), c, nil, name, prefix)
}

// DefineCascadeIndex declares that deleting a parent row deletes every
// row of via's table whose via entry starts with prefix(parent key). It
// answers DefineCascadePrefix's refusals, and ErrMisuse for a nil or
// unique via index.
func DefineCascadeIndex[PK, PV, CK, CV any](parent *Table[PK, PV], via *Index[CK, CV], name string, prefix func(PK) []byte) error {
	if via == nil || via.def == nil {
		return declined(parent.table(), fmt.Errorf("%w: cascade %q: the via index is nil or was not made by DefineIndex", ErrMisuse, name))
	}
	return defineCascade(parent.table(), via.def.table, via.def, name, prefix)
}

func defineCascade[PK any](parent, child *tableDef, via *indexDef, name string, prefix func(PK) []byte) error {
	if parent == nil {
		return declined(child, fmt.Errorf("%w: cascade %q: the parent table is nil or was not made by DefineTable", ErrMisuse, name))
	}
	s := parent.ns.schema
	if err := s.refuse(nil); err != nil {
		return err
	}
	if child == nil {
		return s.refuse(fmt.Errorf("%w: cascade %q: the child table is nil or was not made by DefineTable", ErrMisuse, name))
	}
	if r := checkCascade(parent, child, via, name, prefix == nil); r != "" {
		return s.refuse(fmt.Errorf("%w: cascade %q of table %q: %s", ErrMisuse, name, parent.id, r))
	}
	parent.cascades = append(parent.cascades, &cascadeDef{
		parent: parent, child: child, via: via, name: name,
		prefix: func(pk any) []byte { k, _ := pk.(PK); return prefix(k) },
	})
	return nil
}

func checkCascade(parent, child *tableDef, via *indexDef, name string, nilPrefix bool) string {
	s := parent.ns.schema
	switch {
	case child.ns.schema != s:
		return "the parent and the child tables belong to two schemas"
	case s.sealed.Load():
		return errSealed
	case nilPrefix:
		return "the prefix function is nil"
	case !validID(name):
		return "a name " + idChars
	case s.cascadeNamed(parent.ns, name):
		return "the name is taken by another cascade of the parent's namespace"
	case via != nil && via.unique:
		return fmt.Sprintf("the via index %q is unique; a cascade reads a non-unique index", via.name)
	}
	return ""
}

func (s *Schema) cascadeNamed(ns *Namespace, name string) bool {
	for _, d := range s.tables {
		if d.ns == ns && slices.ContainsFunc(d.cascades, func(cs *cascadeDef) bool { return cs.name == name }) {
			return true
		}
	}
	return false
}

// cascadeRefusals are the seal's refusals of the schema's cascades: one
// from a clearable namespace's table into a durable one's, whose clear
// would delete kept rows, and every cascade on a cycle.
func (s *Schema) cascadeRefusals() []string {
	var out []string
	for _, d := range s.tables {
		for _, cs := range d.cascades {
			at := fmt.Sprintf("cascade %q from table %q to %q", cs.name, cs.parent.id, cs.child.id)
			if cs.parent.ns.clearable && !cs.child.ns.clearable {
				out = append(out, at+": a cascade from a clearable namespace's table never reaches a durable one's")
			}
			if reaches(cs.child, cs.parent) {
				out = append(out, at+": the cascades form a cycle")
			}
		}
	}
	return out
}

// reaches reports whether a delete in from can cascade to a row of to.
func reaches(from, to *tableDef) bool {
	seen := map[*tableDef]bool{}
	queue := []*tableDef{from}
	for len(queue) > 0 {
		d := queue[0]
		queue = queue[1:]
		if d == to {
			return true
		}
		if seen[d] {
			continue
		}
		seen[d] = true
		for _, cs := range d.cascades {
			queue = append(queue, cs.child)
		}
	}
	return false
}

// childHit is one child row a cascade's walk reaches: its encoded key and
// stored bytes, copied, with its canonical key and a fresh decode.
type childHit struct {
	k, v       any
	key, value []byte
}

// children is the first level of cs's walk from the parent row at the
// encoded key parent, whose canonical key is pk: every child row a delete
// of the parent reaches, read and decoded afresh before any write. seen
// reports and records each planned row, so a row reached twice is deleted
// once. A child that does not decode answers its *CorruptError, and so
// does a via entry that does not split, names no stored row or names one
// whose entries lack it, naming the via index, so a stale entry never
// deletes another parent's child.
func (cs *cascadeDef) children(tx *bbolt.Tx, fp func([]byte) string, parent []byte, pk any, seen func(d *tableDef, key []byte) bool) ([]childHit, error) {
	d := cs.child
	tb := tableBucket(tx, d)
	if err := d.requireBuckets(tb); err != nil {
		return nil, err
	}
	p, err := cs.prefixOf(pk, func() string { return fp(parent) })
	if err != nil {
		return nil, err
	}
	if cs.via == nil {
		return d.prefixChildren(tb.Bucket(rowsBucket), p, fp, seen)
	}
	return cs.viaChildren(tb, p, fp, seen)
}

// prefixOf runs cs's prefix function over the parent's canonical key pk
// under a recover; a panic answers a *CallbackError of kind prefix keyed
// by the parent row's fingerprint fp.
func (cs *cascadeDef) prefixOf(pk any, fp func() string) ([]byte, error) {
	var p []byte
	if pe := catch(func() { p = cs.prefix(pk) }); pe != nil {
		return nil, &CallbackError{Kind: CallbackPrefix, Name: cs.qualified(), Key: fp(), Err: pe}
	}
	return p, nil
}

// prefixChildren reads every row of d's rows bucket whose key starts with p.
func (d *tableDef) prefixChildren(rows *bbolt.Bucket, p []byte, fp func([]byte) string, seen func(d *tableDef, key []byte) bool) ([]childHit, error) {
	var hits []childHit
	c := rows.Cursor()
	for k, v := c.Seek(p); k != nil && bytes.HasPrefix(k, p); k, v = c.Next() {
		if seen(d, k) {
			continue
		}
		if v == nil && rows.Bucket(k) != nil {
			return nil, d.undecodable(bytes.Clone(k), fp(k))
		}
		h, err := d.hit(bytes.Clone(k), bytes.Clone(v), fp)
		if err != nil {
			return nil, err
		}
		hits = append(hits, h)
	}
	return hits, nil
}

// viaChildren reads every row whose via entry's index key starts with p,
// keeping a row only when its own entries hold that entry. Every entry is
// judged, a row's second entry included, before seen may skip the row:
// otherwise a stale entry after a valid one would commit the delete and
// stay behind naming the deleted row.
func (cs *cascadeDef) viaChildren(tb *bbolt.Bucket, p []byte, fp func([]byte) string, seen func(d *tableDef, key []byte) bool) ([]childHit, error) {
	d := cs.child
	rows := tb.Bucket(rowsBucket)
	var hits []childHit
	derived := map[string][]Entry{}
	start := escapeKey(nil, p)
	c := tb.Bucket(cs.via.bucket).Cursor()
	for sk, _ := c.Seek(start); sk != nil && bytes.HasPrefix(sk, start); sk, _ = c.Next() {
		indexKey, rowKey, ok := splitNonUnique(sk)
		if !ok {
			return nil, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: cs.via.name, What: CorruptIndexEntry}
		}
		entries, judged := derived[string(rowKey)]
		var h childHit
		if !judged {
			var err error
			if h, entries, err = cs.viaRow(rows, rowKey, fp); err != nil {
				return nil, err
			}
			derived[string(rowKey)] = entries
		}
		if !slices.ContainsFunc(entries, func(e Entry) bool { return bytes.Equal(e.Key, indexKey) }) {
			return nil, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: cs.via.name, Key: fp(rowKey), What: CorruptIndexStale}
		}
		if judged || seen(d, rowKey) {
			continue
		}
		hits = append(hits, h)
	}
	return hits, nil
}

// viaRow reads the child row a via entry names and the entries its value
// derives for the via index.
func (cs *cascadeDef) viaRow(rows *bbolt.Bucket, rowKey []byte, fp func([]byte) string) (childHit, []Entry, error) {
	d := cs.child
	stored, _, ok, nested := d.rowAt(rows, rowKey)
	if !ok {
		return childHit{}, nil, &CorruptError{Namespace: d.ns.name, Table: d.name, Index: cs.via.name, Key: fp(rowKey), What: CorruptIndexDangling}
	}
	if nested {
		return childHit{}, nil, d.undecodable(rowKey, fp(rowKey))
	}
	h, err := d.hit(rowKey, stored, fp)
	if err != nil {
		return childHit{}, nil, err
	}
	entries, err := cs.via.entriesOf(h.k, h.v, rowKey, func() string { return fp(rowKey) })
	return h, entries, err
}

// hit reads one child row of d: its key parsed and what its derived
// structures read decoded afresh, each refusal its *CorruptError.
func (d *tableDef) hit(key, value []byte, fp func([]byte) string) (childHit, error) {
	corrupt := func(what CorruptWhat) error {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp(key), What: what}
	}
	k, err := d.parse(bytes.Clone(key))
	if err != nil {
		return childHit{}, corrupt(CorruptRowKey)
	}
	v, err := d.value(key, value, false)
	if err != nil {
		return childHit{}, d.undecodable(key, fp(key))
	}
	return childHit{k: k, v: v, key: key, value: value}, nil
}
