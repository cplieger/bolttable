package bolttable

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// CascadeOptions configures a cascade.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type CascadeOptions[PK, CK, CV any] struct {
	// Revision is never empty. It changes whenever prefix, Owner or
	// OwnerKey changes which children a parent owns, and when Owner or
	// OwnerKey is added, removed or switched.
	Revision string
	// Owner names a child's owner from the child row; OwnerKey from the
	// child's key alone. At most one; with neither, a check cannot count
	// orphans. ok false means the child has no owner and is never an
	// orphan.
	Owner    func(ck CK, cv *CV) (pk PK, ok bool, err error)
	OwnerKey func(ck CK) (pk PK, ok bool, err error)
}

// Cascade is a declared cascade: deleting a parent row deletes the child
// rows it names, in the same transaction.
type Cascade struct{ def *cascadeDef }

// The owner kinds of a cascade's stored identity.
const (
	ownerNone byte = iota
	ownerRow
	ownerKey
)

// Keep per-open state off cascadeDef because opens of the same schema share it.
type cascadeDef struct {
	parent, child *tableDef
	via           *indexDef // the child index a via cascade reads; nil for a prefix cascade
	prefix        func(pk any) []byte
	owner         func(ck, cv any) (pk any, ok bool, err error)
	ownerKey      func(ck any) (pk any, ok bool, err error)
	childTable    any // the *Table[CK, CV] of child
	parentTable   any // the *Table[PK, PV] of parent
	name          string
	revision      string
}

func (cs *cascadeDef) qualified() string { return qualified(cs.parent.ns.name, cs.name) }

func (cs *cascadeDef) ownerKind() byte {
	switch {
	case cs.owner != nil:
		return ownerRow
	case cs.ownerKey != nil:
		return ownerKey
	}
	return ownerNone
}

// The manifest stores this layout. Keep it readable by cascadeEnds and
// cascadeFields so existing cascade identities still resolve.
func (cs *cascadeDef) identity() []byte {
	var backing []byte
	if cs.via != nil {
		backing = appendString(appendString(appendString(nil, cs.child.id), cs.via.name), cs.via.revision)
	}
	b := appendString(appendString(appendString(nil, cs.name), cs.parent.id), cs.child.id)
	b = append(appendBytes(b, backing), cs.ownerKind())
	return appendString(b, cs.revision)
}

// DefineCascadePrefix declares that deleting a parent row deletes every
// child row whose key starts with prefix(parent key). name follows the ID
// character rules and is unique among the cascades of the parent's
// namespace. It answers ErrMisuse, naming the cascade and the rule, for a
// nil table or prefix, tables of two schemas, both Owner and OwnerKey, a
// Revision outside the declared-revision rules, an empty Revision (the
// message carries a fresh random one to paste), or a sealed schema.
func DefineCascadePrefix[PK, PV, CK, CV any](parent *Table[PK, PV],
	child *Table[CK, CV], name string, prefix func(PK) []byte,
	o CascadeOptions[PK, CK, CV],
) (*Cascade, error) {
	return defineCascade(parent.table(), child.table(), nil, parent, child, name, prefix, o)
}

// DefineCascadeIndex declares that deleting a parent row deletes every
// row of via's table whose via entry starts with prefix(parent key). It
// answers DefineCascadePrefix's refusals, and ErrMisuse for a nil or
// unique via index.
func DefineCascadeIndex[PK, PV, CK, CV any](parent *Table[PK, PV],
	via *Index[CK, CV], name string, prefix func(PK) []byte,
	o CascadeOptions[PK, CK, CV],
) (*Cascade, error) {
	if via == nil || via.def == nil {
		return nil, declined(parent.table(), fmt.Errorf("%w: cascade %q: the via index is nil or was not made by DefineIndex", ErrMisuse, name))
	}
	return defineCascade(parent.table(), via.def.table, via.def, parent, &Table[CK, CV]{def: via.def.table}, name, prefix, o)
}

func defineCascade[PK, CK, CV any](parent, child *tableDef, via *indexDef, parentTable TableRef, childTable *Table[CK, CV], name string,
	prefix func(PK) []byte, o CascadeOptions[PK, CK, CV],
) (*Cascade, error) {
	if parent == nil {
		return nil, declined(child, fmt.Errorf("%w: cascade %q: the parent table is nil or was not made by DefineTable", ErrMisuse, name))
	}
	s := parent.ns.schema
	if err := s.refuse(nil); err != nil {
		return nil, err
	}
	if child == nil {
		return nil, s.refuse(fmt.Errorf("%w: cascade %q: the child table is nil or was not made by DefineTable", ErrMisuse, name))
	}
	if r := checkCascade(parent, child, via, name, o.Revision, prefix == nil, o.Owner != nil && o.OwnerKey != nil); r != "" {
		return nil, s.refuse(fmt.Errorf("%w: cascade %q of table %q: %s", ErrMisuse, name, parent.id, r))
	}
	cs := &cascadeDef{
		parent: parent, child: child, via: via, parentTable: parentTable, childTable: childTable, name: name, revision: o.Revision,
		prefix: func(pk any) []byte { k, _ := pk.(PK); return prefix(k) },
	}
	if o.Owner != nil {
		cs.owner = func(ck, cv any) (any, bool, error) {
			k, _ := ck.(CK)
			v, _ := cv.(*CV)
			return o.Owner(k, v)
		}
	}
	if o.OwnerKey != nil {
		cs.ownerKey = func(ck any) (any, bool, error) { k, _ := ck.(CK); return o.OwnerKey(k) }
	}
	parent.cascades = append(parent.cascades, cs)
	return &Cascade{def: cs}, nil
}

func checkCascade(parent, child *tableDef, via *indexDef, name, revision string, nilPrefix, bothOwners bool) string {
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
	case bothOwners:
		return "Owner and OwnerKey are both set; a cascade names its owner by at most one"
	case via != nil && via.unique:
		return fmt.Sprintf("the via index %q is unique; a cascade reads a non-unique index", via.name)
	}
	return persistedRevision(revision, "CascadeOptions")
}

func (s *Schema) cascadeNamed(ns *Namespace, name string) bool {
	for _, d := range s.tables {
		if d.ns == ns && slices.ContainsFunc(d.cascades, func(cs *cascadeDef) bool { return cs.name == name }) {
			return true
		}
	}
	return false
}

// Reject cascades from clearable tables into durable tables because
// clearing the parent would reach rows that must be kept.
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

// Check only buckets the walk reads so it can run in a read-only open
// while unrelated child structures are pending a writable open.
func (cs *cascadeDef) requireWalked(tb *bbolt.Bucket) error {
	d := cs.child
	switch {
	case tb == nil || tb.Bucket(rowsBucket) == nil:
		return &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptMissing}
	case cs.via != nil && tb.Bucket(cs.via.bucket) == nil:
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Index: cs.via.name, What: CorruptMissing}
	}
	return nil
}

// Require all child buckets because deleting a child can write buckets
// the walk never reads.
func (cs *cascadeDef) deleteChildren(tx *bbolt.Tx, fp func([]byte) string, parent []byte, pk any, seen func(d *tableDef, key []byte) bool) ([]childHit, error) {
	if err := cs.child.requireBuckets(tableBucket(tx, cs.child)); err != nil {
		return nil, err
	}
	return cs.children(tx, fp, parent, pk, seen)
}

// A childHit owns its encoded key and value bytes so the delete plan can
// keep using them when writes begin.
type childHit struct {
	k, v       any
	key, value []byte
}

// Share seen across a delete plan so overlapping cascades include each
// child only once.
func (cs *cascadeDef) children(tx *bbolt.Tx, fp func([]byte) string, parent []byte, pk any, seen func(d *tableDef, key []byte) bool) ([]childHit, error) {
	d := cs.child
	tb := tableBucket(tx, d)
	if err := cs.requireWalked(tb); err != nil {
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

func (cs *cascadeDef) prefixOf(pk any, fp func() string) ([]byte, error) {
	var p []byte
	if pe := catch(func() { p = cs.prefix(pk) }); pe != nil {
		return nil, &CallbackError{Kind: CallbackPrefix, Name: cs.qualified(), Key: fp(), Err: pe}
	}
	return p, nil
}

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
		h, err := d.hit(bytes.Clone(k), bytes.Clone(d.headerPrefix(v)), fp)
		if err != nil {
			return nil, err
		}
		hits = append(hits, h)
	}
	return hits, nil
}

// Match each entry against the row's derived keys so a stale entry
// cannot select the wrong child. Check before deduplication so a
// stale duplicate cannot survive the deletion.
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

func (d *tableDef) hit(key, value []byte, fp func([]byte) string) (childHit, error) {
	corrupt := func(what CorruptWhat) error {
		return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp(key), What: what}
	}
	k, err := d.parse(bytes.Clone(key))
	if err != nil {
		return childHit{}, corrupt(CorruptRowKey)
	}
	v, err := d.readDerived(value, false)
	if err != nil {
		return childHit{}, d.undecodable(key, fp(key))
	}
	return childHit{k: k, v: v, key: key, value: value}, nil
}

func init() {
	seam.DescribeCascade = func(c any) (seam.Declaration, bool) {
		cs, ok := c.(*Cascade)
		if !ok || cs == nil || cs.def == nil {
			return seam.Declaration{}, false
		}
		d := cs.def
		return seam.Declaration{
			Schema: d.parent.ns.schema, Table: d.childTable, Parent: d.parentTable, Key: d.child.appendKey,
			Name: d.qualified(), Revision: d.revision,
		}, true
	}
	seam.CascadeOwner = func(c, k, v any) ([]byte, bool, error) {
		cs, ok := c.(*Cascade)
		if !ok || cs == nil || cs.def == nil {
			return nil, false, fmt.Errorf("%w: %T is not a cascade", ErrMisuse, c)
		}
		return cs.def.ownerOf(k, v)
	}
	seam.CascadeChildren = func(r, c any, parent []byte) ([][]byte, error) {
		cs, ok := c.(*Cascade)
		rt, isRead := r.(*ReadTx)
		if !ok || cs == nil || cs.def == nil || !isRead {
			return nil, fmt.Errorf("%w: %T and %T are not a read transaction and a cascade", ErrMisuse, r, c)
		}
		return cs.def.childKeys(rt, parent)
	}
}

// On success, declared distinguishes a missing owner callback from one
// that returned ok false.
func (cs *cascadeDef) ownerOf(k, v any) (parent []byte, declared bool, err error) {
	if cs.owner == nil && cs.ownerKey == nil {
		return nil, false, nil
	}
	pe := catch(func() {
		var pk any
		var ok bool
		if cs.owner != nil {
			pk, ok, err = cs.owner(k, v)
		} else {
			pk, ok, err = cs.ownerKey(k)
		}
		if err == nil && ok {
			parent = cs.parent.appendKey(pk)
		}
	})
	switch {
	case pe != nil:
		return nil, false, &CallbackError{Kind: CallbackOwner, Name: cs.qualified(), Err: pe}
	case err != nil:
		return nil, true, &CallbackError{Kind: CallbackOwner, Name: cs.qualified(), Err: err}
	}
	return parent, true, nil
}

// Use the index read gate so a pending index cannot serve the walk even
// when a bucket already exists at its name.
func (cs *cascadeDef) childKeys(r *ReadTx, parent []byte) ([][]byte, error) {
	absent, err := r.admitRead(cs.child, "CascadeChildren")
	if err == nil && !absent && cs.via != nil {
		absent, err = r.admitIndex(cs.via, "CascadeChildren")
	}
	if err != nil || absent {
		return nil, err
	}
	pk, err := cs.parent.parse(bytes.Clone(parent))
	if err != nil {
		return nil, fmt.Errorf("%w: cascade %s: the parent key does not parse", ErrMisuse, cs.qualified())
	}
	seen := map[string]bool{}
	hits, err := cs.children(r.tx, r.fingerprint, parent, pk, func(_ *tableDef, key []byte) bool {
		was := seen[string(key)]
		seen[string(key)] = true
		return was
	})
	if err != nil {
		return nil, err
	}
	keys := make([][]byte, len(hits))
	for i, h := range hits {
		keys[i] = h.key
	}
	return keys, nil
}
