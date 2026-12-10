package bolttable

import (
	"cmp"
	"crypto/sha256"
	"slices"
	"sync/atomic"

	"go.etcd.io/bbolt"
)

// Tx is a write transaction. It is valid only while the function it was
// passed to runs; afterwards every method that returns an error answers
// ErrTxDone, and Read answers the value it answered before.
type Tx struct {
	read ReadTx
}

// Read returns a ReadTx over this transaction that sees its own writes.
func (tx *Tx) Read() *ReadTx { return &tx.read }

// ReadTx reads one consistent snapshot. It is valid only while the
// function View passed it to runs, or while its Tx is.
type ReadTx struct {
	tx     *bbolt.Tx
	schema *Schema
	done   *atomic.Bool // shared with the Tx it belongs to
}

func newTx(tx *bbolt.Tx, s *Schema) *Tx {
	return &Tx{read: ReadTx{tx: tx, schema: s, done: new(atomic.Bool)}}
}

func newReadTx(tx *bbolt.Tx, s *Schema) *ReadTx {
	return &ReadTx{tx: tx, schema: s, done: new(atomic.Bool)}
}

// end marks the transaction ended for every later call.
func (r *ReadTx) end() { r.done.Store(true) }

// Declarations returns the declaration digest of every namespace the
// file stores, as this transaction's snapshot holds it, sorted by
// namespace ID, with Declared set from the open's schema. A damaged
// manifest answers its *CorruptError.
func (r *ReadTx) Declarations() ([]DeclarationDigest, error) {
	if r.done.Load() {
		return nil, ErrTxDone
	}
	manifests, err := storedManifests(r.tx)
	if err != nil {
		return nil, err
	}
	out := make([]DeclarationDigest, 0, len(manifests))
	for _, m := range manifests {
		b, end := m.encode()
		out = append(out, DeclarationDigest{Namespace: m.namespace, Digest: sha256.Sum256(b[:end]), Declared: r.schema.declares(m.namespace)})
	}
	slices.SortFunc(out, func(a, b DeclarationDigest) int { return cmp.Compare(a.Namespace, b.Namespace) })
	return out, nil
}

// declares reports whether s declares the namespace id.
func (s *Schema) declares(id string) bool {
	return slices.ContainsFunc(s.namespaces, func(ns *Namespace) bool { return ns.id == id })
}
