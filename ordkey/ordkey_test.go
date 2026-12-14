package ordkey_test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2/ordkey"
)

type kind uint8

const (
	kBytes kind = iota
	kString
	kInt64
	kUint64
	kTime
)

// kinds is the number of kinds.
const kinds = int(kTime) + 1

var kindNames = [kinds]string{"bytes", "string", "int64", "uint64", "time"}

// component is one value of a tuple, with the kind and direction of the
// Append call that writes it.
type component struct {
	t    time.Time
	b    []byte // bytes and string
	i    int64
	u    uint64
	kind kind
	desc bool
}

// yearOne is the seconds from 0001-01-01 to the Unix epoch; time.Time
// counts its whole seconds from year one.
const yearOne = 62135596800

// instant is the Time s whole seconds and ns nanoseconds after 0001-01-01
// UTC; every int64 s is a Time.
func instant(s int64, ns uint32) time.Time {
	return time.Unix(int64(uint64(s)-yearOne), int64(ns)).UTC()
}

func seconds(t time.Time) int64 { return int64(uint64(t.Unix()) + yearOne) }

func (c component) String() string {
	dir := "asc"
	if c.desc {
		dir = "desc"
	}
	var v string
	switch c.kind {
	case kBytes, kString:
		v = fmt.Sprintf("%q", c.b)
	case kInt64:
		v = fmt.Sprint(c.i)
	case kUint64:
		v = fmt.Sprint(c.u)
	case kTime:
		v = fmt.Sprintf("%ds+%dns", seconds(c.t), c.t.Nanosecond())
	}
	return dir + " " + kindNames[c.kind] + " " + v
}

func str(s string) component    { return component{kind: kString, b: []byte(s)} }
func byt(s string) component    { return component{kind: kBytes, b: []byte(s)} }
func i64(v int64) component     { return component{kind: kInt64, i: v} }
func u64(v uint64) component    { return component{kind: kUint64, u: v} }
func tim(v time.Time) component { return component{kind: kTime, t: v} }
func both(c component) []component {
	d := c
	d.desc = true
	return []component{c, d}
}

func desc(c component) component { return both(c)[1] }

func appendComponent(dst []byte, c component) []byte {
	switch c.kind {
	case kBytes:
		if c.desc {
			return ordkey.AppendBytesDesc(dst, c.b)
		}
		return ordkey.AppendBytes(dst, c.b)
	case kString:
		if c.desc {
			return ordkey.AppendStringDesc(dst, string(c.b))
		}
		return ordkey.AppendString(dst, string(c.b))
	case kInt64:
		if c.desc {
			return ordkey.AppendInt64Desc(dst, c.i)
		}
		return ordkey.AppendInt64(dst, c.i)
	case kUint64:
		if c.desc {
			return ordkey.AppendUint64Desc(dst, c.u)
		}
		return ordkey.AppendUint64(dst, c.u)
	default:
		if c.desc {
			return ordkey.AppendTimeDesc(dst, c.t)
		}
		return ordkey.AppendTime(dst, c.t)
	}
}

func encode(tuple ...component) []byte {
	var b []byte
	for _, c := range tuple {
		b = appendComponent(b, c)
	}
	return b
}

// read reads the next component with the Read method of call's kind and
// direction.
func read(r *ordkey.Reader, call component) (component, error) {
	c := component{kind: call.kind, desc: call.desc}
	var err error
	var s string
	switch {
	case c.kind == kBytes && c.desc:
		c.b, err = r.ReadBytesDesc()
	case c.kind == kBytes:
		c.b, err = r.ReadBytes()
	case c.kind == kString && c.desc:
		s, err = r.ReadStringDesc()
		c.b = []byte(s)
	case c.kind == kString:
		s, err = r.ReadString()
		c.b = []byte(s)
	case c.kind == kInt64 && c.desc:
		c.i, err = r.ReadInt64Desc()
	case c.kind == kInt64:
		c.i, err = r.ReadInt64()
	case c.kind == kUint64 && c.desc:
		c.u, err = r.ReadUint64Desc()
	case c.kind == kUint64:
		c.u, err = r.ReadUint64()
	case c.desc:
		c.t, err = r.ReadTimeDesc()
	default:
		c.t, err = r.ReadTime()
	}
	return c, err
}

// every is one call of each kind and direction.
var every = func() []component {
	var cs []component
	for k := range kinds {
		cs = append(cs, both(component{kind: kind(k)})...)
	}
	return cs
}()

// compareComponents orders a and b, of one kind and direction, logically.
func compareComponents(a, b component) int {
	var c int
	switch a.kind {
	case kBytes, kString:
		c = bytes.Compare(a.b, b.b)
	case kInt64:
		c = cmp.Compare(a.i, b.i)
	case kUint64:
		c = cmp.Compare(a.u, b.u)
	case kTime:
		c = a.t.Compare(b.t)
	}
	if a.desc {
		return -c
	}
	return c
}

// compareTuples orders two tuples of one layout logically: the first
// differing component decides, and a prefix sorts first.
func compareTuples(a, b []component) int {
	for i := range min(len(a), len(b)) {
		if c := compareComponents(a[i], b[i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

// checkRoundTrip reads tuple's encoding back with the matching calls and
// Done.
func checkRoundTrip(t *testing.T, tuple []component) {
	t.Helper()
	enc := encode(tuple...)
	r := ordkey.NewReader(enc)
	for i, want := range tuple {
		got, err := read(r, want)
		if err != nil {
			t.Fatalf("component %d (%s) of % X: %v", i, want, enc, err)
		}
		if !bytes.Equal(got.b, want.b) || got.i != want.i || got.u != want.u {
			t.Errorf("component %d: read %s, want %s", i, got, want)
		}
		if !got.t.Equal(want.t) || got.t.Location() != time.UTC {
			t.Errorf("component %d: read %v, want %v in UTC", i, got.t, want.t)
		}
	}
	if err := r.Done(); err != nil {
		t.Errorf("Done after every component of % X: %v", enc, err)
	}
}

var (
	earliest = instant(math.MinInt64, 0)
	latest   = instant(math.MaxInt64, 999_999_999)
)

// shared16 is a 16-byte head, so the long boundary values differ only at
// byte 17.
const shared16 = "owner/repository"

// boundaries is each kind's boundary values.
var boundaries = [kinds][]component{
	kBytes: {
		byt(""), byt("\x00"), byt("\x00\x00"), byt("\x00\x01"), byt("\x00\xff"), byt("\x01"), byt("a"),
		byt("a\x00"), byt("a\x00b"), byt("a\xff"), byt("ab"), byt("\xff"), byt("\xff\x00"), byt("\xff\xff"),
		byt(shared16 + "\x00"), byt(shared16 + "\x01"),
	},
	kString: {
		str(""), str("\x00"), str("\x00\x01"), str("a"), str("a\x00"), str("ab"), str("\xff\xfe"), str("\xff\xff"),
		str(shared16 + "\x00"), str(shared16 + "\x01"),
	},
	kInt64:  {i64(math.MinInt64), i64(math.MinInt64 + 1), i64(-1), i64(0), i64(1), i64(math.MaxInt64)},
	kUint64: {u64(0), u64(1), u64(1 << 63), u64(math.MaxUint64)},
	kTime: {
		tim(earliest), tim(instant(math.MinInt64, 999_999_999)), tim(time.Time{}), tim(time.Unix(-1, 999_999_999)),
		tim(time.Unix(0, 0)), tim(time.Unix(0, 1)), tim(instant(math.MaxInt64, 0)), tim(latest),
	},
}

func TestExtremes(t *testing.T) {
	if !instant(0, 0).Equal(time.Time{}) || seconds(time.Time{}) != 0 {
		t.Fatal("the test's year-one seconds do not count from the zero Time")
	}
	for k, vs := range boundaries {
		for _, d := range []bool{false, true} {
			name := kindNames[k]
			if d {
				name += "_desc"
			}
			t.Run(name, func(t *testing.T) {
				for _, a := range vs {
					a.desc = d
					checkRoundTrip(t, []component{a})
					for _, b := range vs {
						b.desc = d
						ea, eb := encode(a), encode(b)
						if got, want := cmp.Compare(bytes.Compare(ea, eb), 0), compareComponents(a, b); got != want {
							t.Errorf("%s (% X) against %s (% X) compares %d, want %d", a, ea, b, eb, got, want)
						}
					}
				}
			})
		}
	}
	t.Run("one_instant", func(t *testing.T) {
		now := time.Now()
		for _, v := range []time.Time{now.Round(0), now.UTC(), now.In(time.FixedZone("east", 3600))} {
			if got, want := ordkey.AppendTime(nil, v), ordkey.AppendTime(nil, now); !bytes.Equal(got, want) {
				t.Errorf("AppendTime(%v) is % X, AppendTime(%v) % X", v, got, now, want)
			}
			if got, want := ordkey.AppendTimeDesc(nil, v), ordkey.AppendTimeDesc(nil, now); !bytes.Equal(got, want) {
				t.Errorf("AppendTimeDesc(%v) is % X, AppendTimeDesc(%v) % X", v, got, now, want)
			}
		}
	})
}

// unmarshalTime is the Time Time.UnmarshalBinary makes of s seconds after
// year one and ns nanoseconds in UTC; it does not check ns against 1e9.
func unmarshalTime(t *testing.T, s int64, ns uint32) time.Time {
	t.Helper()
	b := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64([]byte{1}, uint64(s)), ns)
	var v time.Time
	if err := v.UnmarshalBinary(append(b, 0xff, 0xff)); err != nil {
		t.Fatal(err)
	}
	if v.Nanosecond() != int(ns) {
		t.Fatalf("Time.UnmarshalBinary now answers %d nanoseconds for %d", v.Nanosecond(), ns)
	}
	return v
}

func TestTimeWithASecondOfNanoseconds(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   time.Time
		want time.Time
	}{
		{"carries_the_second", unmarshalTime(t, 0, 1e9), instant(1, 0)},
		{"saturates_at_the_latest_instant", unmarshalTime(t, math.MaxInt64, 1e9), latest},
	} {
		for _, c := range both(tim(tc.in)) {
			name := tc.name
			if c.desc {
				name += "_desc"
			}
			t.Run(name, func(t *testing.T) {
				w := tim(tc.want)
				w.desc = c.desc
				enc := encode(c)
				if want := encode(w); !bytes.Equal(enc, want) {
					t.Errorf("a Time of %d seconds and %d nanoseconds encodes as % X, want % X", seconds(tc.in), tc.in.Nanosecond(), enc, want)
				}
				r := ordkey.NewReader(enc)
				got, err := read(r, c)
				if err != nil || !got.t.Equal(tc.want) {
					t.Errorf("% X reads as %v, %v, want %v", enc, got.t, err, tc.want)
				}
				if err := r.Done(); err != nil {
					t.Errorf("Done after the time: %v", err)
				}
			})
		}
	}
}

func TestParentNeverMatchesChild(t *testing.T) {
	// Each key outside the range continues or follows the prefix: it sorts
	// above the range when its strings are ascending and below it when they
	// are descending.
	for _, tc := range []struct {
		name  string
		s     func(string) component
		below bool
	}{
		{"ascending", str, false},
		{"descending", func(s string) component { return desc(str(s)) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lo := encode(tc.s("a"))
			hi := ordkey.PrefixEnd(lo)
			for _, k := range [][]component{{tc.s("a")}, {tc.s("a"), i64(1)}, {tc.s("a"), tc.s("")}} {
				if enc := encode(k...); bytes.Compare(lo, enc) > 0 || bytes.Compare(enc, hi) >= 0 {
					t.Errorf("[% X, % X) does not hold %v (% X)", lo, hi, k, enc)
				}
			}
			for _, k := range [][]component{{tc.s("ab")}, {tc.s("a\x00")}, {tc.s("b")}} {
				enc := encode(k...)
				if tc.below && bytes.Compare(enc, lo) >= 0 {
					t.Errorf("%v (% X) does not sort below [% X, % X)", k, enc, lo, hi)
				}
				if !tc.below && bytes.Compare(enc, hi) < 0 {
					t.Errorf("%v (% X) does not sort above [% X, % X)", k, enc, lo, hi)
				}
			}
		})
	}
}

// storedText is a value no error message may hold.
const storedText = "row-text"

func TestKindMismatchIsMalformed(t *testing.T) {
	var values []component
	for _, v := range []component{byt(storedText), str(storedText), i64(-7), u64(7), tim(time.Unix(0, 0))} {
		values = append(values, both(v)...)
	}
	for _, c := range values {
		for _, call := range every {
			if call.kind == c.kind && call.desc == c.desc {
				continue
			}
			r := ordkey.NewReader(encode(c))
			_, err := read(r, call)
			if !errors.Is(err, ordkey.ErrMalformed) {
				t.Errorf("a %s read of %s answered %v, want ErrMalformed", call, c, err)
				continue
			}
			if strings.Contains(err.Error(), storedText) {
				t.Errorf("a %s read of %s answered %q, which holds the stored value", call, c, err)
			}
			if _, err := read(r, c); err != nil {
				t.Errorf("after a failed %s read, the %s read failed: %v", call, c, err)
			}
			if err := r.Done(); err != nil {
				t.Errorf("after a failed %s read and the %s read, Done: %v", call, c, err)
			}
		}
	}
	t.Run("payloads", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			input []byte
			call  component
		}{
			{"empty", nil, i64(0)},
			{"short_int64", []byte{0x20, 0x80, 0}, i64(0)},
			{"short_time", []byte{0x30, 0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, tim(time.Time{})},
			{"nanoseconds_too_large", []byte{0x30, 0x80, 0, 0, 0, 0, 0, 0, 0, 0x3b, 0x9a, 0xca, 0x00}, tim(time.Time{})},
			{"desc_nanoseconds_too_large", []byte{0xb0, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xc4, 0x65, 0x35, 0xff}, desc(tim(time.Time{}))},
			{"unterminated_bytes", []byte{0x10, 0x61}, byt("")},
			{"bytes_ending_in_escape", []byte{0x10, 0x61, 0x00}, byt("")},
			{"bytes_bad_escape", []byte{0x10, 0x00, 0x02, 0x00, 0x01}, byt("")},
			{"desc_bytes_bad_escape", []byte{0x90, 0xff, 0x01, 0xff, 0xfe}, desc(byt(""))},
			{"desc_unterminated_string", []byte{0x91, 0x9e}, desc(str(""))},
			{"desc_string_with_ascending_terminator", []byte{0x91, 0x00, 0x01}, desc(str(""))},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := ordkey.NewReader(tc.input)
				before := *r
				if _, err := read(r, tc.call); !errors.Is(err, ordkey.ErrMalformed) {
					t.Errorf("% X read as %s answered %v, want ErrMalformed", tc.input, tc.call, err)
				}
				if !reflect.DeepEqual(before, *r) {
					t.Errorf("the failed read of % X moved the reader", tc.input)
				}
			})
		}
	})
}

func TestDoneRefusesTrailingBytes(t *testing.T) {
	enc := encode(str("a"), i64(1))
	if err := ordkey.NewReader(nil).Done(); err != nil {
		t.Errorf("Done over no bytes: %v", err)
	}
	r := ordkey.NewReader(enc)
	if err := r.Done(); !errors.Is(err, ordkey.ErrTrailing) {
		t.Errorf("Done before any read: %v, want ErrTrailing", err)
	}
	if _, err := r.ReadString(); err != nil {
		t.Fatal(err)
	}
	if err := r.Done(); !errors.Is(err, ordkey.ErrTrailing) {
		t.Errorf("Done with the int64 left: %v, want ErrTrailing", err)
	}
	if _, err := r.ReadInt64(); err != nil {
		t.Fatal(err)
	}
	if err := r.Done(); err != nil {
		t.Errorf("Done after every component: %v", err)
	}
	r = ordkey.NewReader(append(enc, 0x00))
	if _, err := r.ReadString(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadInt64(); err != nil {
		t.Fatal(err)
	}
	if err := r.Done(); !errors.Is(err, ordkey.ErrTrailing) {
		t.Errorf("Done with one stray byte left: %v, want ErrTrailing", err)
	}
}

// spare copies b into a slice whose spare capacity holds a marker, so a
// write past b's length shows.
func spare(b []byte) []byte {
	return append(slices.Clone(b), bytes.Repeat([]byte{0xaa}, 8)...)[:len(b)]
}

func TestInputsAreNeverModified(t *testing.T) {
	for _, vs := range boundaries {
		for _, v := range vs {
			for _, c := range both(v) {
				c.b = spare(c.b)
				value := slices.Clone(c.b[:cap(c.b)])
				dst := spare([]byte("pre"))
				dstAll := slices.Clone(dst[:cap(dst)])
				out := appendComponent(dst, c)
				if !bytes.Equal(dst[:cap(dst)], dstAll) || !bytes.HasPrefix(out, []byte("pre")) {
					t.Errorf("appending %s changed dst's array into % X or answered % X without dst", c, dst[:cap(dst)], out)
				}
				if !bytes.Equal(c.b[:cap(c.b)], value) {
					t.Errorf("appending %s changed its value's bytes into % X", c, c.b[:cap(c.b)])
				}
				key := spare(out[len(dst):])
				stored := slices.Clone(key[:cap(key)])
				r := ordkey.NewReader(key)
				read1 := 0
				for _, call := range every {
					got, err := read(r, call)
					if err == nil {
						read1++
					}
					for i := range got.b {
						got.b[i] ^= 0x55
					}
				}
				if err := r.Done(); read1 != 1 || err != nil {
					t.Errorf("%d reads of %s succeeded, want the matching one, and Done answered %v", read1, c, err)
				}
				end := ordkey.PrefixEnd(key)
				for i := range end {
					end[i] ^= 0x55
				}
				if !bytes.Equal(key[:cap(key)], stored) {
					t.Errorf("reading %s or PrefixEnd changed the key into % X, or answered bytes sharing it", c, key[:cap(key)])
				}
			}
		}
	}
}

func TestAppendersNeverWriteIntoSpareCapacity(t *testing.T) {
	t.Run("shared_prefix", func(t *testing.T) {
		p := append(make([]byte, 0, 64), encode(str("p"))...)
		for _, vs := range boundaries {
			for _, d := range []bool{false, true} {
				a, b := vs[0], vs[len(vs)-1]
				a.desc, b.desc = d, d
				lo, hi := appendComponent(p, a), appendComponent(p, b)
				if want := encode(str("p"), a); !bytes.Equal(lo, want) {
					t.Errorf("(\"p\", %s) appended to a shared prefix is % X, want % X", a, lo, want)
				}
				if want := encode(str("p"), b); !bytes.Equal(hi, want) {
					t.Errorf("(\"p\", %s) appended to a shared prefix is % X, want % X", b, hi, want)
				}
			}
		}
	})
	t.Run("value_over_its_own_bytes", func(t *testing.T) {
		b := []byte("ab")
		if got, want := ordkey.AppendBytes(b[:0], b), []byte{0x10, 0x61, 0x62, 0x00, 0x01}; !bytes.Equal(got, want) {
			t.Errorf("AppendBytes(b[:0], b) over \"ab\" is % X, want % X", got, want)
		}
		if got, want := ordkey.AppendBytesDesc(b[:0], b), []byte{0x90, 0x9e, 0x9d, 0xff, 0xfe}; !bytes.Equal(got, want) {
			t.Errorf("AppendBytesDesc(b[:0], b) over \"ab\" is % X, want % X", got, want)
		}
	})
}

const goldenPath = "testdata/ordkey.golden"

// goldenValues are TestGoldenBytes' fixed values, each written in both
// directions.
var goldenValues = []component{
	byt(""), byt("a"), byt("a\x00b"), byt("\x00"), byt("\x00\x01"), byt("\xff"),
	str(""), str("a"), str("ab"), str("\xff\xfe"),
	i64(math.MinInt64), i64(-1), i64(0), i64(1), i64(math.MaxInt64),
	u64(0), u64(1), u64(math.MaxUint64),
	tim(time.Time{}), tim(time.Unix(0, 0)), tim(earliest), tim(latest),
	tim(time.Date(2026, 12, 5, 18, 0, 0, 123_456_789, time.UTC)),
}

func TestGoldenBytes(t *testing.T) {
	var b strings.Builder
	lines := map[string]string{}
	for _, v := range goldenValues {
		for _, c := range both(v) {
			hex := fmt.Sprintf("% X", encode(c))
			lines[c.String()] = hex
			fmt.Fprintf(&b, "%s: %s\n", c, hex)
		}
	}
	for label, want := range map[string]string{
		`asc string "a"`:                  "11 61 00 01",
		`desc string "a"`:                 "91 9E FF FE",
		`asc bytes "a\x00b"`:              "10 61 00 FF 62 00 01",
		`asc bytes ""`:                    "10 00 01",
		`asc int64 -1`:                    "20 7F FF FF FF FF FF FF FF",
		`asc int64 0`:                     "20 80 00 00 00 00 00 00 00",
		`desc int64 0`:                    "A0 7F FF FF FF FF FF FF FF",
		`asc uint64 18446744073709551615`: "21 FF FF FF FF FF FF FF FF",
		`asc time 0s+0ns`:                 "30 80 00 00 00 00 00 00 00 00 00 00 00",
		`asc time 62135596800s+0ns`:       "30 80 00 00 0E 77 91 F7 00 00 00 00 00",
	} {
		if got := lines[label]; got != want {
			t.Errorf("%s encodes as %q, want %q (the documented key layout)", label, got, want)
		}
	}
	got := b.String()
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(goldenPath, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("%v; write it with UPDATE_GOLDEN=1 go test ./ordkey/ -run TestGoldenBytes", err)
	}
	if string(want) != got {
		t.Errorf("%s differs from the encoder, a change of the o1 layout; regenerate with UPDATE_GOLDEN=1 go test ./ordkey/ -run TestGoldenBytes only for a new layout\ngot:\n%s", goldenPath, got)
	}
}
