package bolttable

import "errors"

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
// health check or an outage page that shows no error text. It tries the
// classes in the order of the constants, so an error matching two takes the
// first. ok is false for nil, for an error that matches no sentinel of the
// module (the caller's own error), and for every error that is no outage of
// the store: ErrLocked, domain answers, programming errors, input refusals,
// a declared function's failure outside an open refusal, and context errors.
func OutageClass(err error) (class string, ok bool) {
	for _, c := range outageClasses {
		for _, s := range c.sentinels {
			if errors.Is(err, s) {
				return c.class, true
			}
		}
	}
	return "", false
}
