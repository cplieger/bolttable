package bolttable_test

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
)

// roundTrip checks that k encodes after dst's bytes to want and parses back
// to k.
func roundTrip[K any](t *testing.T, c bolttable.KeyCodec[K], k K, want []byte, equal func(a, b K) bool) {
	t.Helper()
	b := c.AppendKey([]byte{0xee}, k)
	if !bytes.Equal(b, append([]byte{0xee}, want...)) {
		t.Errorf("%s: AppendKey(%v) = %x, want ee%x", c.Format(), k, b, want)
	}
	got, err := c.ParseKey(bytes.Clone(want))
	if err != nil || !equal(got, k) {
		t.Errorf("%s: ParseKey(%x) = %v, %v; want %v", c.Format(), want, got, err, k)
	}
}

func eq[K comparable](a, b K) bool { return a == b }

func TestLibraryKeyCodecLayouts(t *testing.T) {
	roundTrip(t, bolttable.Uint64Key{}, 0, make([]byte, 8), eq)
	roundTrip(t, bolttable.Uint64Key{}, 0x0102030405060708, []byte{1, 2, 3, 4, 5, 6, 7, 8}, eq)
	roundTrip(t, bolttable.Uint64Key{}, math.MaxUint64, bytes.Repeat([]byte{0xff}, 8), eq)
	roundTrip(t, bolttable.BytesKey{}, []byte{0, 1, 0xff}, []byte{0, 1, 0xff}, bytes.Equal)
	// The two cases of the golden file example the key codecs' format shows.
	roundTrip(t, bolttable.StringKey{}, "", mustHex(t, "110001"), eq)
	roundTrip(t, bolttable.StringKey{}, "abc", mustHex(t, "116162630001"), eq)
	roundTrip(t, bolttable.StringKey{}, "a\x00b", ordkey.AppendString(nil, "a\x00b"), eq)
	roundTrip(t, bolttable.Int64Key{}, math.MinInt64, ordkey.AppendInt64(nil, math.MinInt64), eq)
	roundTrip(t, bolttable.Int64Key{}, -1, ordkey.AppendInt64(nil, -1), eq)
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLibraryKeyCodecsRefuseOtherLayouts(t *testing.T) {
	for _, n := range []int{0, 7, 9} {
		if _, err := (bolttable.Uint64Key{}).ParseKey(make([]byte, n)); err == nil {
			t.Errorf("Uint64Key parsed %d bytes", n)
		}
	}
	two := ordkey.AppendString(ordkey.AppendString(nil, "a"), "b")
	if _, err := (bolttable.StringKey{}).ParseKey(two); !errors.Is(err, ordkey.ErrTrailing) {
		t.Errorf("StringKey of two components: %v, want ErrTrailing", err)
	}
	str := ordkey.AppendString(nil, "a")
	if _, err := (bolttable.Int64Key{}).ParseKey(str); !errors.Is(err, ordkey.ErrMalformed) {
		t.Errorf("Int64Key of a string component: %v, want ErrMalformed", err)
	}
	if _, err := (bolttable.StringKey{}).ParseKey(ordkey.AppendStringDesc(nil, "a")); !errors.Is(err, ordkey.ErrMalformed) {
		t.Errorf("StringKey of a descending component: %v, want ErrMalformed", err)
	}
}

// pair is a two-component OrderedKey key.
type pair struct {
	A string
	B int64
}

func appendPair(dst []byte, k pair) []byte {
	return ordkey.AppendInt64(ordkey.AppendString(dst, k.A), k.B)
}

func TestOrderedKeyRefusesTrailingBytes(t *testing.T) {
	firstOnly := bolttable.OrderedKey("dev.app.pair", appendPair,
		func(r *ordkey.Reader) (pair, error) {
			a, err := r.ReadString()
			return pair{A: a}, err
		})
	if _, err := firstOnly.ParseKey(appendPair(nil, pair{"a", 1})); !errors.Is(err, ordkey.ErrTrailing) {
		t.Errorf("ParseKey of a key with an unread component: %v, want ErrTrailing", err)
	}
	full := bolttable.OrderedKey("dev.app.pair", appendPair,
		func(r *ordkey.Reader) (pair, error) {
			a, err := r.ReadString()
			if err != nil {
				return pair{}, err
			}
			b, err := r.ReadInt64()
			return pair{a, b}, err
		})
	k := pair{"a", -3}
	got, err := full.ParseKey(appendPair(nil, k))
	if err != nil || got != k {
		t.Errorf("ParseKey = %v, %v; want %v", got, err, k)
	}
	parseErr := errors.New("parse")
	failing := bolttable.OrderedKey("dev.app.pair", appendPair,
		func(*ordkey.Reader) (pair, error) { return pair{A: "partial"}, parseErr })
	if got, err := failing.ParseKey(appendPair(nil, k)); !errors.Is(err, parseErr) || got != (pair{}) {
		t.Errorf("ParseKey of a failing parseKey = %v, %v; want the zero key and its error", got, err)
	}
}

func TestOrderedKeyParsesACopy(t *testing.T) {
	var kept *ordkey.Reader
	c := bolttable.OrderedKey("dev.app.str", ordkey.AppendString,
		func(r *ordkey.Reader) (string, error) {
			kept = r
			return "x", nil
		})
	stored := ordkey.AppendString(nil, "abc")
	if _, err := c.ParseKey(stored); !errors.Is(err, ordkey.ErrTrailing) {
		t.Fatalf("ParseKey: %v, want ErrTrailing for the unread component", err)
	}
	clear(stored)
	if s, err := kept.ReadString(); err != nil || s != "abc" {
		t.Errorf("the kept Reader read %q, %v after the caller's bytes changed; want the bytes ParseKey was given", s, err)
	}
}

// TestLibraryCodecNamesStay: every table of every file names its codecs, so
// another name for one reads as another layout.
func TestLibraryCodecNamesStay(t *testing.T) {
	for want, got := range map[string]string{
		"bolttable.uint64": bolttable.Uint64Key{}.Format(), "bolttable.bytes": bolttable.BytesKey{}.Format(), "bolttable.string": bolttable.StringKey{}.Format(),
		"bolttable.int64": bolttable.Int64Key{}.Format(), "bolttable.json": bolttable.JSON[row]().Format(),
	} {
		if got != want {
			t.Errorf("format %q, want %q", got, want)
		}
	}
}
