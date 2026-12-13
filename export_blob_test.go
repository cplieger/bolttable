package bolttable

// ParseBlobHeader parses the header at the start of a blob row's stored
// value, without the length check against the payload.
func ParseBlobHeader(b []byte) (BlobHeader, error) { return parseBlobHeader(b) }

// EncodeBlobHeader is the stored form of h, BlobHeaderSize bytes.
func EncodeBlobHeader(h BlobHeader) []byte { return appendBlobHeader(nil, h) }

// SetPayloadReadHook sets the seam that sees every library read of a
// blob row's payload bytes, with the table and the bytes read, and
// answers the function that clears it.
func SetPayloadReadHook(fn func(table string, n int)) func() {
	payloadReadHook = fn
	return func() { payloadReadHook = nil }
}
