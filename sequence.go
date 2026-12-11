package bolttable

import "errors"

var errUnbuilt = errors.New("bolttable: not built")

// NextID allocates the table's next sequence value.
func (t *Table[K, V]) NextID(tx *Tx) (uint64, error) { return 0, errUnbuilt }

// Sequence answers the table's sequence in r's snapshot.
func (t *Table[K, V]) Sequence(r *ReadTx) (uint64, error) { return 0, errUnbuilt }

// RaiseSequence raises the table's sequence to floor.
func (t *Table[K, V]) RaiseSequence(tx *Tx, floor uint64) error { return errUnbuilt }
