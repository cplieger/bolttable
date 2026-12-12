package bolttable

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"runtime/debug"
	"slices"
	"sync/atomic"

	"go.etcd.io/bbolt"
)

// Tx is a write transaction. It is valid only while the function it was
// passed to runs; afterwards every method that returns an error answers
// ErrTxDone, and Read answers the value it answered before.
type Tx struct {
	fault error // the first fault a mutation returned
	phys  *physical
	read  ReadTx
}

// Read returns a ReadTx over this transaction that sees its own writes.
func (tx *Tx) Read() *ReadTx { return &tx.read }

// ReadTx reads one consistent snapshot. It is valid only while the
// function View passed it to runs, or while its Tx is.
type ReadTx struct {
	tx     *bbolt.Tx
	schema *Schema
	done   *atomic.Bool // shared with the Tx it belongs to
	// refused, set on a read-only open, answers a read of a table the
	// open did not admit, or absent for one the file does not hold.
	refused func(d *tableDef) (absent bool, err error)
}

func newTx(p *physical, s *Schema) *Tx {
	return &Tx{phys: p, read: ReadTx{tx: p.tx, schema: s, done: new(atomic.Bool)}}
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
	entries, err := guardRead(func() ([]entry, error) { return manifestEntries(r.tx) })
	if err != nil {
		return nil, err
	}
	manifests, err := decodeManifests(entries)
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

// guardRead runs read, which makes only engine calls and copies, and
// answers ErrInvalidFile for a panic or memory fault in it: the engine
// panics on a page it cannot read, such as one of no valid type.
func guardRead[T any](read func() (T, error)) (v T, err error) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if p := recover(); p != nil {
			what := "the engine panicked reading a page"
			if isFault(p) {
				what = "a memory fault reading a page"
			}
			var zero T
			v, err = zero, fmt.Errorf("%w: %s", ErrInvalidFile, what)
		}
	}()
	return read()
}

// declares reports whether s declares the namespace id.
func (s *Schema) declares(id string) bool {
	return slices.ContainsFunc(s.namespaces, func(ns *Namespace) bool { return ns.id == id })
}
