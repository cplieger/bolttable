package changefeed

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// wireEpoch is a view's epoch of one open of a source: the first 16 bytes of
// HMAC-SHA-256 under the feed's key over the open's epoch and the view's id,
// in hex. A reader learns neither the open's epoch nor the view's id, and two
// views' epochs of one open share nothing.
func (f *Feed) wireEpoch(open, viewID [16]byte) string {
	m := hmac.New(sha256.New, f.key[:])
	m.Write(open[:])
	m.Write(viewID[:])
	return hex.EncodeToString(m.Sum(nil)[:16])
}
