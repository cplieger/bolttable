package bolttable

// ParseBlobHeader parses the header at the start of a blob row's stored
// value, without the length check against the payload.
func ParseBlobHeader(b []byte) (BlobHeader, error) { return parseBlobHeader(b) }

func EncodeBlobHeader(h BlobHeader) []byte { return appendBlobHeader(nil, h) }

// Install and clear this global hook with no concurrent blob decodes.
func SetPayloadReadHook(fn func(table string, n int)) func() {
	payloadReadHook = fn
	return func() { payloadReadHook = nil }
}
