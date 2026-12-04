package bolttable

// Outage classes, in the order OutageClass tries them.
const (
	ClassNewer          = "newer"
	ClassUpgradePending = "upgrade_pending"
	ClassUpgradeBlocked = "upgrade_blocked"
	ClassDamaged        = "damaged"
	ClassFormat         = "format"
	ClassUnwritable     = "unwritable"
	ClassUnreadable     = "unreadable"
)

// outageClasses is every class with the sentinels that mean it, in the
// order OutageClass tries them.
var outageClasses = [...]struct {
	class     string
	sentinels []error
}{
	{ClassNewer, []error{ErrNewerBuild}},
	{ClassUpgradePending, []error{ErrUpgradePending}},
	{ClassUpgradeBlocked, []error{ErrUpgradeBlocked, ErrIndexQuarantined}},
	{ClassDamaged, []error{ErrInvalidFile, ErrCorrupt}},
	{ClassFormat, []error{ErrFormat}},
	{ClassUnwritable, []error{
		ErrCommit, ErrCommitUnknown, ErrWriteFenced, ErrFileRefused,
		ErrUpgrade, ErrSequenceExhausted, ErrFloorsUnknown,
	}},
	{ClassUnreadable, []error{ErrClosed, ErrCloseFailed, ErrInternal}},
}

// OutageClass names the outage an error from this module means, for a
// health check or an outage page that shows no error text. It reads every
// error in err's tree except those a *CallbackError wraps, which are a
// declared function's own, and answers the first class, in the order of
// the constants, that one of them matches. ok is false for nil, for the
// caller's own error, and for every error that is no outage of the store:
// ErrLocked, domain answers, programming errors, input refusals, a
// declared function's failure outside an open refusal, and context errors.
func OutageClass(err error) (class string, ok bool) {
	if i := classRank(err); i < len(outageClasses) {
		return outageClasses[i].class, true
	}
	return "", false
}

// classRank answers the index in outageClasses of the first class an error
// in err's tree matches, len(outageClasses) for none.
func classRank(err error) int {
	if err == nil {
		return len(outageClasses)
	}
	best := nodeRank(err)
	if _, ok := err.(*CallbackError); ok {
		return best
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		best = min(best, classRank(u.Unwrap()))
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			best = min(best, classRank(e))
		}
	}
	return best
}

// nodeRank is classRank for err alone, matched as errors.Is matches one
// error of a tree.
func nodeRank(err error) int {
	is, hasIs := err.(interface{ Is(error) bool })
	for i, c := range outageClasses {
		for _, s := range c.sentinels {
			// s is a pointer, so == never panics on an uncomparable err.
			if err == s || hasIs && is.Is(s) {
				return i
			}
		}
	}
	return len(outageClasses)
}
