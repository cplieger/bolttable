package bolttable

import (
	"context"
	"unicode/utf8"
)

type labelKey struct{}

// maxLabel is the longest label kept, in bytes.
const maxLabel = 64

// WithLabel returns ctx labelled with the operation's name for the
// library's log lines and its record of calls in flight. A label over 64
// bytes is cut at the last UTF-8 rune boundary at or below 64 bytes, so a
// valid label stays valid UTF-8.
func WithLabel(ctx context.Context, label string) context.Context {
	if len(label) > maxLabel {
		cut := maxLabel
		for cut > 0 && !utf8.RuneStart(label[cut]) {
			cut--
		}
		label = label[:cut]
	}
	return context.WithValue(ctx, labelKey{}, label)
}

// labelOf answers ctx's label, empty when it has none.
func labelOf(ctx context.Context) string {
	l, _ := ctx.Value(labelKey{}).(string)
	return l
}
