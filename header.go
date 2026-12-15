package bolttable

import (
	"encoding/binary"
	"errors"
	"time"
)

// blobFraming is the framing number a blob row's value starts with. A row
// written by another framing does not parse, so it is never misread.
const blobFraming = 0x01

var errBlobHeader = errors.New("bolttable: blob header does not parse")

// parseBlobHeader parses the header at the start of a blob row's stored
// value: the framing number, Base as big-endian int64 Unix nanoseconds,
// Size as big-endian uint64, then the payload's SHA-256. It reads only the
// first BlobHeaderSize bytes and keeps none of b.
func parseBlobHeader(b []byte) (BlobHeader, error) {
	if len(b) < BlobHeaderSize || b[0] != blobFraming {
		return BlobHeader{}, errBlobHeader
	}
	h := BlobHeader{
		Base: time.Unix(0, int64(binary.BigEndian.Uint64(b[1:9]))).UTC(), //nolint:gosec // G115: Base is stored as an int64's two's complement bits
		Size: binary.BigEndian.Uint64(b[9:17]),
	}
	copy(h.SHA256[:], b[17:BlobHeaderSize])
	return h, nil
}

// appendBlobHeader appends h's stored form, BlobHeaderSize bytes.
func appendBlobHeader(dst []byte, h BlobHeader) []byte {
	dst = append(dst, blobFraming)
	dst = binary.BigEndian.AppendUint64(dst, uint64(h.Base.UnixNano()))
	dst = binary.BigEndian.AppendUint64(dst, h.Size)
	return append(dst, h.SHA256[:]...)
}

// payloadReadHook, nil outside tests, sees every library read of a blob
// row's payload, with the table and the bytes read.
var payloadReadHook func(table string, n int)

// headerPrefix answers the part of a stored value a header-only read
// keeps: the whole value for a table whose codec is not Blobs, else at
// most its first BlobHeaderSize bytes.
func (d *tableDef) headerPrefix(v []byte) []byte {
	if d.blobs && len(v) > BlobHeaderSize {
		return v[:BlobHeaderSize]
	}
	return v
}
