package bolttable_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// FuzzParseDigest_roundTrip checks that ParseDigest accepts exactly the
// strings FormatDigest prints.
func FuzzParseDigest_roundTrip(f *testing.F) {
	f.Add("sha256:" + strings.Repeat("0a", 32))
	f.Add("sha256:" + strings.Repeat("0A", 32))
	f.Add("sha256:")
	f.Add("")
	f.Add("sha256:" + strings.Repeat("f", 63) + "g")
	f.Fuzz(func(t *testing.T, s string) {
		d, err := bolttable.ParseDigest(s)
		if err != nil {
			if !errors.Is(err, bolttable.ErrMisuse) {
				t.Fatalf("ParseDigest(%q): %v, want ErrMisuse", s, err)
			}
			return
		}
		if got := bolttable.FormatDigest(d); got != s {
			t.Fatalf("ParseDigest accepted %q, which prints as %q", s, got)
		}
	})
}
