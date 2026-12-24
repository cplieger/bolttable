package bolttable

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

// recordSum is the length of the checksum a stored record starts with.
const recordSum = 4

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// sum is the checksum of value stored at key in d. It covers the table and
// the key too, so a record that turns up in another place does not pass.
func (d *tableDef) sum(key, value []byte) uint32 {
	c := crc32.Update(0, castagnoli, binary.AppendUvarint([]byte(d.id), uint64(len(key))))
	return crc32.Update(crc32.Update(c, castagnoli, key), castagnoli, value)
}

// seal is value, an encoded record, as d stores it at key.
func (d *tableDef) seal(key, value []byte) []byte {
	b := binary.BigEndian.AppendUint32(make([]byte, 0, recordSum+len(value)), d.sum(key, value))
	return append(b, value...)
}

// unseal answers the encoded record in stored, a part of it, when it is what
// was stored at key in d.
func (d *tableDef) unseal(key, stored []byte) ([]byte, error) {
	if len(stored) < recordSum || binary.BigEndian.Uint32(stored) != d.sum(key, stored[recordSum:]) {
		return nil, errDamaged
	}
	return stored[recordSum:], nil
}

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
