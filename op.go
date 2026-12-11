package bolttable

import (
	"context"
	"time"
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

// SetOp binds op to the transaction. It is called at most once per
// transaction, before the transaction's first mutation; a second call, a
// call after a mutation, or an op with a zero Now or one outside
// [time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64-int64(time.Hour))]
// answers ErrMisuse, a fault. A Batch rerun gets a new Tx with no Op bound,
// so fn calls SetOp again.
func (tx *Tx) SetOp(op Op) error { return nil }

// Op returns the bound Op, and false when none is bound.
func (tx *Tx) Op() (Op, bool) { return Op{}, false }

// WithLabel returns ctx labelled with the operation's name for the
// library's log lines and its record of calls in flight. A label over 64
// bytes is cut at the last UTF-8 rune boundary at or below 64 bytes, so a
// valid label stays valid UTF-8.
func WithLabel(ctx context.Context, label string) context.Context { return ctx }
