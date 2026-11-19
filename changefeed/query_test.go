package changefeed

import (
	"encoding"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// textValue is a query value type as an HTTP binder handles it.
type textValue interface {
	encoding.TextMarshaler
	MaxBytes() int
	Refusal() string
}

const testEpoch = "0123456789abcdef0123456789abcdef"

// longKinds is n distinct kind names of 32 bytes each.
func longKinds(n int) []string {
	kinds := make([]string, n)
	for i := range kinds {
		kinds[i] = "k" + strings.Repeat("x", 29) + strconv.Itoa(10+i)
	}
	return kinds
}

func TestQueryOneSpelling(t *testing.T) {
	cases := []struct {
		name   string
		value  func() (encoding.TextUnmarshaler, textValue)
		accept []string
		refuse []string
	}{{
		name:   "source",
		value:  func() (encoding.TextUnmarshaler, textValue) { var v SourceName; return &v, &v },
		accept: []string{"store", "a", "settings_2", "s" + strings.Repeat("0", 31)},
		refuse: []string{"", "_accounts", "2fa", "Store", "sto-re", "store ", "s" + strings.Repeat("0", 32)},
	}, {
		name:   "epoch",
		value:  func() (encoding.TextUnmarshaler, textValue) { var v Epoch; return &v, &v },
		accept: []string{testEpoch, strings.Repeat("f", 32)},
		refuse: []string{"", strings.ToUpper(testEpoch), testEpoch[:31], testEpoch + "0", strings.Repeat("g", 32), " " + testEpoch[1:]},
	}, {
		name:   "kinds",
		value:  func() (encoding.TextUnmarshaler, textValue) { var v KindList; return &v, &v },
		accept: []string{"runs", "runs,budgets", "budgets,runs", "_x,2fa", strings.Join(longKinds(64), ",")},
		refuse: []string{
			"", ",", "runs,", ",runs", "runs,,budgets", "runs,runs", "runs,budgets,runs", "Runs", "run-s",
			"runs, budgets", strings.Repeat("k", 33), strings.Join(append(longKinds(64)[1:], "a", "b"), ","),
		},
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, text := range c.accept {
				in, out := c.value()
				if err := in.UnmarshalText([]byte(text)); err != nil {
					t.Errorf("UnmarshalText(%q) = %v, want nil", text, err)
					continue
				}
				if got, err := out.MarshalText(); err != nil || string(got) != text {
					t.Errorf("MarshalText after %q = %q, %v, want the same text", text, got, err)
				}
			}
			for _, text := range c.refuse {
				in, _ := c.value()
				if err := in.UnmarshalText([]byte(text)); err == nil {
					t.Errorf("UnmarshalText(%q) = nil, want a refusal", text)
				}
			}
		})
	}
}

func TestQueryBounds(t *testing.T) {
	cases := []struct {
		name     string
		value    textValue
		maxBytes int
	}{
		{"source", SourceName(""), 32},
		{"epoch", Epoch(""), 32},
		{"kinds", KindList(nil), 64*32 + 63},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := c.value.MaxBytes(); got != c.maxBytes {
				t.Errorf("MaxBytes() = %d, want %d", got, c.maxBytes)
			}
			if got := c.value.Refusal(); got != codeMalformed {
				t.Errorf("Refusal() = %q, want %q", got, codeMalformed)
			}
		})
	}
	t.Run("longest kind list fits", func(t *testing.T) {
		if n := len(strings.Join(longKinds(64), ",")); n != KindList(nil).MaxBytes() {
			t.Errorf("64 kinds of 32 bytes join to %d bytes, want MaxBytes %d", n, KindList(nil).MaxBytes())
		}
	})
}

func TestKindListKeepsOrder(t *testing.T) {
	var l KindList
	if err := l.UnmarshalText([]byte("runs,budgets,alerts")); err != nil {
		t.Fatal(err)
	}
	if want := (KindList{"runs", "budgets", "alerts"}); !slices.Equal(l, want) {
		t.Errorf("kinds = %q, want %q", l, want)
	}
}

func TestQueryWireNames(t *testing.T) {
	b, err := json.Marshal(Query{Source: "store", Epoch: testEpoch, Since: 7, Kinds: KindList{"runs", "budgets"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"source":"store","epoch":"` + testEpoch + `","kinds":"runs,budgets","since":7}`; string(b) != want {
		t.Errorf("query = %s, want %s", b, want)
	}
	b, err = json.Marshal(Query{Source: "store", Epoch: testEpoch})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"source":"store","epoch":"` + testEpoch + `","since":0}`; string(b) != want {
		t.Errorf("query without kinds = %s, want %s", b, want)
	}
}
