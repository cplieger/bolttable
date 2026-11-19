package settingstore

import (
	"encoding/hex"
	"testing"
)

// The vectors are httpwire's own (tag_test.go TestTagString and
// TestOpenToken), so the tag a store answers is the one httpwire reads.
func TestTagText(t *testing.T) {
	open := [8]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}
	for name, tc := range map[string]struct {
		want string
		tag  tag
	}{
		"a_revision":     {"0123456789abcdef.7", tag{open: open, rev: 7}},
		"revision_zero":  {"0000000000000000.0", tag{}},
		"the_largest":    {"ffffffffffffffff.18446744073709551615", tag{open: [8]byte{255, 255, 255, 255, 255, 255, 255, 255}, rev: 1<<64 - 1}},
		"a_ten_revision": {"0123456789abcdef.10", tag{open: open, rev: 10}},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tc.tag.String(); got != tc.want {
				t.Errorf("String() = %q, want %q", got, tc.want)
			}
			if b, err := tc.tag.MarshalText(); err != nil || string(b) != tc.want {
				t.Errorf("MarshalText() = %q, %v; want %q", b, err, tc.want)
			}
		})
	}
	var counting, ones, zero [16]byte
	for i := range counting {
		counting[i] = byte(i)
		ones[i] = 0xff
	}
	for name, tc := range map[string]struct {
		want  string
		epoch [16]byte
	}{
		"counting_bytes": {"65942214c7deb99b", counting},
		"all_ones":       {"d7e37dfdabcc6850", ones},
		"all_zero":       {"de707aeb27c908a3", zero},
	} {
		t.Run(name, func(t *testing.T) {
			if got := openToken(tc.epoch); hex.EncodeToString(got[:]) != tc.want {
				t.Errorf("openToken = %x, want %s", got, tc.want)
			}
		})
	}
}
