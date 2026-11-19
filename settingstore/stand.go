package settingstore

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// fieldError is one refusal at a JSON path of the document.
type fieldError struct {
	Path    string
	Code    string
	Message string
}

// tag is a section's revision bound to the open of the file it lives in.
type tag struct {
	open [8]byte
	rev  uint64
}

// openToken answers the first 8 bytes of SHA-256("httpwire tag\x00" ||
// epoch), so a tag never carries the raw epoch of the open it names.
func openToken(epoch [16]byte) [8]byte {
	h := sha256.New()
	h.Write([]byte("httpwire tag\x00"))
	h.Write(epoch[:])
	var t [8]byte
	copy(t[:], h.Sum(nil))
	return t
}

// String answers "<16 lowercase hex>.<canonical decimal>".
func (t tag) String() string {
	return hex.EncodeToString(t.open[:]) + "." + strconv.FormatUint(t.rev, 10)
}

// MarshalText answers String's text.
func (t tag) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

// atRest seals a secret's plaintext for storage and opens it again. Every
// open that fails answers current false beside its error; current false with
// no error is a value sealed under an earlier key, sealed again at the next
// save.
type atRest interface {
	SealAtRest(purpose string, payload []byte) (string, error)
	OpenAtRest(purpose, value string) (payload []byte, current bool, err error)
}
