package changefeed

import (
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/go/sse/v2/feedwire"
)

// FuzzQuery holds each catch-up query value to one spelling: text a value
// type accepts encodes back to the same bytes and is valid by feedwire's
// grammar, and a kind list names each kind once, at most 64 of them.
func FuzzQuery(f *testing.F) {
	for _, s := range []string{
		"store", "_accounts", "2fa", "", testEpoch, strings.ToUpper(testEpoch), testEpoch[:31],
		"runs", "runs,budgets", "budgets,runs", "runs,runs", "runs,,budgets", "runs,", "Runs",
		strings.Join(longKinds(64), ","), strings.Join(append(longKinds(64), "a"), ","),
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		var source SourceName
		if source.UnmarshalText([]byte(text)) == nil {
			if !feedwire.ValidSource(text) {
				t.Fatalf("source %q accepted outside the source grammar", text)
			}
			if got, _ := source.MarshalText(); string(got) != text || len(text) > source.MaxBytes() {
				t.Fatalf("source %q encodes back as %q (MaxBytes %d)", text, got, source.MaxBytes())
			}
		}
		var epoch Epoch
		if epoch.UnmarshalText([]byte(text)) == nil {
			if !feedwire.ValidEpoch(text) {
				t.Fatalf("epoch %q accepted outside the epoch grammar", text)
			}
			if got, _ := epoch.MarshalText(); string(got) != text {
				t.Fatalf("epoch %q encodes back as %q", text, got)
			}
		}
		var kinds KindList
		if kinds.UnmarshalText([]byte(text)) != nil {
			return
		}
		if len(kinds) == 0 || len(kinds) > 64 || len(text) > kinds.MaxBytes() {
			t.Fatalf("kinds %q accepted as %d kinds", text, len(kinds))
		}
		for _, k := range kinds {
			if !feedwire.ValidKind(k) {
				t.Fatalf("kinds %q accepted kind %q outside the kind grammar", text, k)
			}
		}
		if sorted := slices.Sorted(slices.Values(kinds)); len(slices.Compact(sorted)) != len(kinds) {
			t.Fatalf("kinds %q accepted a repeated kind", text)
		}
		if got, _ := kinds.MarshalText(); string(got) != text {
			t.Fatalf("kinds %q encode back as %q", text, got)
		}
	})
}
