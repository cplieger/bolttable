package bolttable

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

// recordSum is the length of the checksum a stored record starts with.
const recordSum = 4

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// sumOf is the checksum of value stored at key in the table id. It covers the
// table and the key too, so a record that turns up in another place does not
// pass.
func sumOf(id string, key, value []byte) uint32 {
	c := crc32.Update(0, castagnoli, binary.AppendUvarint([]byte(id), uint64(len(key))))
	return crc32.Update(crc32.Update(c, castagnoli, key), castagnoli, value)
}

// sealed is value as it is stored at key in the table id.
func sealed(id string, key, value []byte) []byte {
	b := binary.BigEndian.AppendUint32(make([]byte, 0, recordSum+len(value)), sumOf(id, key, value))
	return append(b, value...)
}

// unsealed answers the value in stored, a part of it, when it is what was
// stored at key in the table id.
func unsealed(id string, key, stored []byte) ([]byte, error) {
	if len(stored) < recordSum || binary.BigEndian.Uint32(stored) != sumOf(id, key, stored[recordSum:]) {
		return nil, errDamaged
	}
	return stored[recordSum:], nil
}

func (d *tableDef) seal(key, value []byte) []byte { return sealed(d.id, key, value) }

func (d *tableDef) unseal(key, stored []byte) ([]byte, error) { return unsealed(d.id, key, stored) }

// countersID is the table name d's totals are sealed under.
func (d *tableDef) countersID() string { return d.id + " totals" }

// value checks and decodes the record stored at key in d; copied reports
// that stored is the caller's own copy, which the value may keep.
func (d *tableDef) value(key, stored []byte, copied bool) (any, error) {
	b, err := d.unseal(key, stored)
	if err != nil {
		return nil, err
	}
	if !copied {
		b = bytes.Clone(b)
	}
	return d.decode(b)
}
