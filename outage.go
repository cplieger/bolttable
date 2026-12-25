package bolttable

import "errors"

// Class names why a file does not serve; its values are the constants
// below, in the order OutageClass checks them.
type Class string

// The outage classes.
const (
	ClassNewer          Class = "newer"
	ClassUpgradeBlocked Class = "upgrade_blocked"
	ClassDamaged        Class = "damaged"
	ClassFormat         Class = "format"
	ClassUnwritable     Class = "unwritable"
	ClassUnreadable     Class = "unreadable"
)

// outageClasses is every class with the sentinels that mean it, in the
// order OutageClass tries them.
var outageClasses = [...]struct {
	class     Class
	sentinels []error
}{
	{ClassNewer, []error{ErrNewerBuild}},
	{ClassUpgradeBlocked, []error{ErrUpgradeBlocked}},
	{ClassDamaged, []error{ErrInvalidFile, ErrCorrupt}},
	{ClassFormat, []error{ErrFormat}},
	{ClassUnwritable, []error{
		ErrCommit, ErrCommitUnknown, ErrWriteFenced, ErrFileRefused, ErrSequenceExhausted, ErrUpgrade,
	}},
	{ClassUnreadable, []error{ErrReadFault, ErrClosed, ErrCloseFailed, ErrInternal}},
}

// Values lists the classes in the order OutageClass checks them, for a wire
// enum.
func (Class) Values() []string {
	out := make([]string, 0, len(outageClasses))
	for _, c := range outageClasses {
		out = append(out, string(c.class))
	}
	return out
}

// ClosedError answers every call refused because its handle is closed.
// It matches ErrClosed and wraps nothing.
type ClosedError struct {
	Store string // the open's Options.Name; empty for a ReadDB
	Class Class  // OutageClass of the closing failure, or ClassUnreadable when it has none
}

// Error names the store and the class.
func (e *ClosedError) Error() string {
	var parts []string
	if e.Store != "" {
		parts = append(parts, "store "+e.Store)
	}
	if e.Class != "" {
		parts = append(parts, "class "+string(e.Class))
	}
	return ErrClosed.Error() + parenthesized(parts)
}

// Is reports whether target is ErrClosed.
func (*ClosedError) Is(target error) bool { return target == ErrClosed }

// OutageClass names why a file does not serve, for an open's failure and
// Live.Err(), so a recovery page or a log line can show it with no error
// text. It tests err with errors.Is against each class's sentinels in the
// order of the constants, so an error matching two classes takes the
// first, and a *CallbackError takes the class of a sentinel its Err wraps.
// ok is false for nil, the caller's own error, context errors, ErrLocked,
// ErrNoSpace, ErrUpgradePending, ErrClearUnacknowledged, the domain
// answers, misuse and input refusals.
func OutageClass(err error) (class Class, ok bool) {
	for _, c := range outageClasses {
		if matchesAny(err, c.sentinels) {
			return c.class, true
		}
	}
	return "", false
}

// Outcome is one of the four outcomes of a write, as WriteOutcome classes
// the answer of Update or Batch. OutcomeWriteFault takes ErrCommit,
// ErrCommitUnknown, ErrWriteFenced, ErrFileRefused, ErrSequenceExhausted,
// ErrUpgrade, ErrReadFault, ErrInternal and ErrCloseFailed;
// OutcomeCorruptRow takes ErrCorrupt, and ErrInvalidFile outside a commit;
// OutcomeRefused takes every other error: a clean refusal, the caller's own
// error, another fault that poisoned the transaction before its commit,
// ErrClearUnacknowledged, ErrLocked and ErrClosed.
type Outcome int

// The outcomes of a write.
const (
	OutcomeCommitted  Outcome = iota // err is nil
	OutcomeRefused                   // nothing of the write committed
	OutcomeWriteFault                // the write failed in storage or may have committed; OutageClass(err) names its class
	OutcomeCorruptRow                // stored bytes do not decode
)

// writeFaults are the sentinels of OutcomeWriteFault.
var writeFaults = []error{
	ErrCommit, ErrCommitUnknown, ErrWriteFenced, ErrFileRefused,
	ErrSequenceExhausted, ErrUpgrade, ErrReadFault, ErrInternal, ErrCloseFailed,
}

// WriteOutcome classes the answer of an Update or a Batch call for the one
// write helper of an app's store package. It tests the write faults before
// the corrupt rows, and like OutageClass it descends into a *CallbackError.
// Only ErrCommitUnknown may have committed: it is the fault a helper ends
// the process for. errors.Is still reaches a fault's errno, and only a
// *CorruptError, which errors.As reaches, names a location. On a Live closed
// by a failure, Live.Err answers the cause for OutageClass. ErrFormat,
// ErrUpgradeBlocked, ErrUpgradePending and ErrNoSpace answer no write.
func WriteOutcome(err error) Outcome {
	switch {
	case err == nil:
		return OutcomeCommitted
	case matchesAny(err, writeFaults):
		return OutcomeWriteFault
	case errors.Is(err, ErrCorrupt), errors.Is(err, ErrInvalidFile):
		return OutcomeCorruptRow
	}
	return OutcomeRefused
}

// matchesAny reports whether errors.Is finds any of sentinels in err.
func matchesAny(err error, sentinels []error) bool {
	for _, s := range sentinels {
		if errors.Is(err, s) {
			return true
		}
	}
	return false
}
