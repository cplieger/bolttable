package bolttable

import "context"

// DeleteDamaged deletes the row at k only when its stored value does not
// decode in tx, and reports whether it deleted one; a row that decodes, or
// no row, answers (false, nil) and writes nothing.
func (t *Table[K, V]) DeleteDamaged(tx *Tx, k K) (deleted bool, err error) {
	return false, nil
}

// DeleteUnparsableRows deletes every row of the table named table whose
// stored key the table's key codec cannot parse, and reports how many it
// deleted.
func DeleteUnparsableRows(ctx context.Context, path string, s *Schema, o Options, table string) (deleted int, err error) {
	return 0, nil
}
