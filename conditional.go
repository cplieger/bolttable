package bolttable

import "fmt"

// condition is the existence decision a write makes at its stored-row
// read.
type condition int

const (
	condNone     condition = iota // Put: an upsert
	condInsert                    // Insert: no row may be stored
	condExisting                  // UpdateExisting: a row must be stored
)

// Insert writes v at k, which must hold no row yet, with every derived
// effect of Put. A stored row, decodable or not, answers ErrExists
// wrapped with the qualified table and the key's fingerprint, and nothing
// is written. Insert is a clean refusal when it answers ErrExists or
// ErrConflict; the transaction stays usable.
func (t *Table[K, V]) Insert(tx *Tx, k K, v *V) error {
	return tx.mutate(func() error { return t.put(tx, k, v, condInsert) })
}

// UpdateExisting replaces the row at k, which must exist, with every
// derived effect of Put. No stored row, a key that can hold none (empty
// or over the key limit) included, answers ErrNotFound wrapped with the
// qualified table and the key's fingerprint, and the row is never created.
// A stored row that does not decode answers its *CorruptError, a fault. A
// byte-identical value is skipped as Put skips it.
func (t *Table[K, V]) UpdateExisting(tx *Tx, k K, v *V) error {
	return tx.mutate(func() error { return t.put(tx, k, v, condExisting) })
}

// decide is the conditional write's answer once the stored row is read,
// before the old row decodes, so damage never reads as absence.
func (w *rowWrite) decide() error {
	switch {
	case w.cond == condInsert && w.found:
		return refused(fmt.Errorf("%w (%s, key %s)", ErrExists, w.d.qualified(), w.fingerprint()))
	case w.cond == condExisting && !w.found:
		return refused(fmt.Errorf("%w (%s, key %s)", ErrNotFound, w.d.qualified(), w.fingerprint()))
	}
	return nil
}
