package bolttable

import (
	"bytes"
	"fmt"

	"go.etcd.io/bbolt"
)

// Subject names one row in the change log: a non-silent table's prefix
// byte followed by the row's stored key bytes.
type Subject []byte

// Subject returns the change-log subject naming k's row in t: t's
// prefix followed by k's stored key bytes. A key the key codec refuses
// answers its error. Table.Key is its inverse.
func (t *Table[K, V]) Subject(k K) (Subject, error) {
	d := t.table()
	if d == nil {
		return nil, fmt.Errorf("%w: Subject of a nil table", ErrMisuse)
	}
	key, err := t.encodeKey(k)
	if err != nil {
		return nil, err
	}
	return d.subject(key), nil
}

// Key turns a subject of t back into its key, the pure inverse of
// Subject. A subject of another table or an empty one answers ErrMisuse;
// a remainder the key codec refuses answers a *CorruptError with What
// CorruptRowKey naming t and an empty Key fingerprint, because no file
// applies. A remainder changed into another valid key parses to that
// key: no parse can tell it apart.
func (t *Table[K, V]) Key(s Subject) (K, error) {
	return t.key(s, func([]byte) string { return "" })
}

// KeyIn is Key for a subject read from r's file (a change-log entry): a
// refused remainder's *CorruptError carries the key fingerprint of r's
// file, so the damage is located in the file it came from.
func (t *Table[K, V]) KeyIn(r *ReadTx, s Subject) (K, error) {
	var zero K
	if r == nil || !r.state.enter() {
		return zero, ErrTxDone
	}
	defer r.state.exit()
	if _, err := r.admitRead(t.table(), "KeyIn"); err != nil {
		return zero, err
	}
	return t.key(s, r.fingerprint)
}

func (t *Table[K, V]) key(s Subject, fp func([]byte) string) (K, error) {
	var zero K
	d := t.table()
	switch {
	case d == nil:
		return zero, fmt.Errorf("%w: Key of a nil table", ErrMisuse)
	case len(s) < 2 || s[0] != d.prefix:
		return zero, fmt.Errorf("%w: a subject that does not name a row of table %s", ErrMisuse, d.qualified())
	case len(s)-1 > bbolt.MaxKeySize:
		return zero, fmt.Errorf("%w: a subject of table %s whose key is over %d bytes", ErrMisuse, d.qualified(), bbolt.MaxKeySize)
	}
	k, err := d.parse(bytes.Clone(s[1:]))
	if err != nil {
		return zero, &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp(s[1:]), What: CorruptRowKey}
	}
	kk, _ := k.(K)
	return kk, nil
}

// subject is the subject of the row at the stored key.
func (d *tableDef) subject(key []byte) Subject {
	return append(append(make(Subject, 0, 1+len(key)), d.prefix), key...)
}

// undecodable is the CorruptRowValue error of the row at key, whose value
// the core codec, or its owner's own decode (Table.Corrupt), refuses; fp is
// the key's fingerprint.
func (d *tableDef) undecodable(key []byte, fp string) *CorruptError {
	return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp, Subject: d.subject(key), What: CorruptRowValue}
}
