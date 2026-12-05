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

// OutageClass names the outage an error from this module, such as an
// open's failure, means for a health check or a page that shows no error
// text: the first class, in the order of the constants, with a sentinel
// errors.Is finds in err. ok is false for nil, the caller's own error and
// every error that is no outage of the store: ErrLocked, domain answers,
// programming errors, input refusals and context errors. A *CallbackError
// answers the class of a sentinel its function's error wraps, even one
// that function read from another store.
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
