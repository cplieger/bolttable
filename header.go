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

// parseBlobHeader accepts a header prefix without reading payload bytes.
// The result owns the header bytes it needs.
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

func appendBlobHeader(dst []byte, h BlobHeader) []byte {
	dst = append(dst, blobFraming)
	dst = binary.BigEndian.AppendUint64(dst, uint64(h.Base.UnixNano()))
	dst = binary.BigEndian.AppendUint64(dst, h.Size)
	return append(dst, h.SHA256[:]...)
}

// payloadReadHook observes full-value decodes on blob tables in tests.
var payloadReadHook func(table string, n int)

func (d *tableDef) headerPrefix(v []byte) []byte {
	if d.blobs && len(v) > BlobHeaderSize {
		return v[:BlobHeaderSize]
	}
	return v
}
