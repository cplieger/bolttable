package bolttable

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"time"
)

// Blob is one blob table row. Put computes the payload's size and hash;
// the caller never supplies them.
type Blob struct {
	// Base is the blob's own time, which retention on its header reads;
	// usually the operation's Op.Now. It is stored as Unix nanoseconds in
	// UTC, without a monotonic reading. A Base outside SetOp's range, the
	// zero time included, makes Append answer an error wrapping ErrMisuse,
	// a codec fault that poisons the write's transaction.
	Base time.Time
	// Data is the payload. Get returns a copy the caller owns, of length
	// Size and never nil; Put stores a nil Data as an empty payload.
	Data []byte
}

// BlobHeader is what a blob row's header holds. The header variants,
// library-started removals, GetBlobHeader, ScanBlobHeaders and Verify
// read it without the payload.
type BlobHeader struct {
	Base   time.Time // UTC
	Size   uint64    // the payload's length in bytes
	SHA256 [32]byte  // the payload's SHA-256
}

// BlobHeaderSize is the stored length of a blob row's header. A blob
// table's MaxValue is its largest payload plus BlobHeaderSize.
const BlobHeaderSize = 49

// BlobOptions configures Blobs.
type BlobOptions struct {
	// Revision is the app's revision of what the payload means; empty is a
	// valid first revision. The codec reports Revision joined to "b1", its
	// framing's library revision.
	Revision string
	// Layout names the payload's encoding (an app's cue encoding, a zip
	// archive) by OpaqueDescriptor's rules; required. A new encoding under
	// one Layout is a Revision change.
	Layout string
}

// Blobs returns the blob codec, format "bolttable.blob". Its descriptor is
// OpaqueDescriptor(o.Layout). It answers ErrMisuse for an empty or invalid
// Layout and an invalid Revision, so it returns an error as DefineTable
// does.
func Blobs(o BlobOptions) (Codec[Blob], error) {
	desc, err := OpaqueDescriptor(o.Layout)
	if err != nil {
		return nil, fmt.Errorf("%w: Blobs: layout %q: a layout follows OpaqueDescriptor's name rules", ErrMisuse, o.Layout)
	}
	if r := checkRevision(o.Revision); r != "" {
		return nil, fmt.Errorf("%w: Blobs: revision %q: %s", ErrMisuse, o.Revision, r)
	}
	return blobCodec{revision: o.Revision, desc: desc}, nil
}

// blobCodec is Blobs' codec. The library tells it from an app codec by
// this type alone, so an app codec whose bytes parse as a header is never
// taken for it.
type blobCodec struct {
	revision string
	desc     Descriptor
}

func (blobCodec) Format() string       { return libraryPrefix + "blob" }
func (c blobCodec) Revision() string   { return c.revision + "+b1" }
func (c blobCodec) Schema() Descriptor { return c.desc }

// Append writes the header, computed from v's payload, then the payload.
func (blobCodec) Append(dst []byte, v *Blob) ([]byte, error) {
	if v.Base.Before(opEarliest) || v.Base.After(opLatest) { // the zero time is before opEarliest
		return nil, fmt.Errorf("%w: a blob's Base %v is outside SetOp's range", ErrMisuse, v.Base)
	}
	h := BlobHeader{Base: v.Base, Size: uint64(len(v.Data)), SHA256: sha256.Sum256(v.Data)}
	dst = appendBlobHeader(dst, h)
	return append(dst, v.Data...), nil
}

// Decode parses the header, checks the payload's length against Size and
// keeps the payload of b, the copy Decode receives, as v.Data.
func (blobCodec) Decode(b []byte, v *Blob) error {
	h, err := parseBlobHeader(b)
	if err != nil {
		return err
	}
	if err := h.checkLength(len(b)); err != nil {
		return err
	}
	v.Base, v.Data = h.Base, b[BlobHeaderSize:len(b):len(b)]
	return nil
}

// errBlobPayload reports a stored blob whose payload length disagrees
// with its header's Size: the row's What is CorruptPayload.
var errBlobPayload = errors.New("bolttable: blob payload length does not match its header")

// checkLength answers errBlobPayload unless a stored value of n bytes
// holds exactly h's payload after the header.
func (h BlobHeader) checkLength(n int) error {
	if uint64(n-BlobHeaderSize) != h.Size { //nolint:gosec // G115: n is at least BlobHeaderSize once the header parsed
		return errBlobPayload
	}
	return nil
}
