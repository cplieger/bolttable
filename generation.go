package bolttable

import (
	"encoding/binary"
	"fmt"
	"slices"

	"go.etcd.io/bbolt"
)

// TableGeneration returns t's Generation: the open's epoch (DB.Epoch) and
// the table generation the table was given when it was created and changed
// when it was last cleared or, in R4, converted. Every open changes its
// epoch half. A quarantined table answers its Generation, since this is a
// read and a clear is how such a clearable table is recovered. It answers
// ErrMisuse for a table of another schema; ErrUpgradePending, in a
// read-only open or in Inspect, for a declared table the file does not
// store (its generation is a value the upgrade would create); and ErrTxDone
// after the transaction ended.
func (r *ReadTx) TableGeneration(t TableRef) (Generation, error) {
	if r == nil || !r.state.enter() {
		return Generation{}, ErrTxDone
	}
	defer r.state.exit()
	var d *tableDef
	if t != nil {
		d = t.table()
	}
	if _, err := r.admitRead(d, "TableGeneration"); err != nil {
		return Generation{}, err
	}
	gen, err := guardRead(func() (uint64, error) { return storedGeneration(r.tx, d) })
	if err != nil {
		return Generation{}, err
	}
	if gen == 0 {
		return Generation{}, fmt.Errorf("%w: table %q: the file does not store it", ErrUpgradePending, d.id)
	}
	var g Generation
	copy(g[:16], r.epoch[:])
	binary.BigEndian.PutUint64(g[16:], gen)
	return g, nil
}

// storedGeneration answers d's table generation as tx's manifest of its
// namespace records it, 0 when the file does not store d, which no stored
// table's generation is.
func storedGeneration(tx *bbolt.Tx, d *tableDef) (uint64, error) {
	entries, err := manifestEntries(tx)
	if err != nil {
		return 0, err
	}
	i := slices.IndexFunc(entries, func(e entry) bool { return string(e.key) == d.ns.id })
	if i < 0 {
		return 0, nil
	}
	m, err := decodeManifests(entries[i : i+1])
	if err != nil {
		return 0, err
	}
	j := slices.IndexFunc(m[0].records, func(rec tableRecord) bool { return rec.id == d.id })
	if j < 0 {
		return 0, nil
	}
	return m[0].records[j].generation, nil
}
