package bolttable

import (
	"context"
	"fmt"
	"math"
	"time"
	"unicode/utf8"
)

// Op is one operation's context: one clock reading and the app's own value.
// Every call and callback of the operation sees the same Op.
type Op struct {
	// Now is the operation's time. Stamp derives from it. It must not be
	// zero.
	Now time.Time
	// App is the app's own value, such as a notice accumulator. The
	// library never reads it.
	App any
}

// The range of Op.Now: every time a later step stores from it, Now plus
// a back-off of up to an hour, is an int64 Unix nanosecond, which
// Time.UnixNano leaves undefined outside it.
var (
	opEarliest = time.Unix(0, math.MinInt64)
	opLatest   = time.Unix(0, math.MaxInt64-int64(time.Hour))
)

// SetOp binds op to the transaction. It is called at most once per
// transaction, before the transaction's first mutation; a second call, a
// call after a mutation, or an op with a zero Now or one outside
// [time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64-int64(time.Hour))]
// answers ErrMisuse, a fault. On a poisoned transaction it binds nothing
// and answers the fault. A Batch rerun gets a new Tx with no Op bound, so
// fn calls SetOp again.
func (tx *Tx) SetOp(op Op) error {
	if tx == nil || !tx.read.state.enter() {
		return ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return tx.fault
	}
	var refused string
	switch {
	case tx.opBound:
		refused = "a second SetOp"
	case tx.mutated:
		refused = "a SetOp after a mutation"
	case op.Now.IsZero():
		refused = "an Op with a zero Now"
	case op.Now.Before(opEarliest) || op.Now.After(opLatest):
		refused = "an Op whose Now is outside the int64 nanosecond range less an hour"
	default:
		tx.op, tx.opBound = op, true
		return nil
	}
	tx.fault = fmt.Errorf("%w: %s", ErrMisuse, refused)
	return tx.fault
}

// Op returns the bound Op, and false when none is bound.
func (tx *Tx) Op() (Op, bool) { return tx.op, tx.opBound }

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
