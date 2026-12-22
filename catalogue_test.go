package bolttable_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// sentinelRow is one exported sentinel with the class OutageClass and the
// outcome WriteOutcome answer for it; class "" is the catalogue's "none".
type sentinelRow struct {
	name    string
	err     error
	class   bolttable.Class
	outcome bolttable.Outcome
}

// typedRow is one value of a typed error: the one sentinel it matches (nil
// for none), its class and outcome, and the text its message must and must
// not hold.
type typedRow struct {
	name    string
	err     error
	match   error
	class   bolttable.Class
	outcome bolttable.Outcome
	parts   []string
	absent  []string
}

const (
	unwritable = bolttable.ClassUnwritable
	unreadable = bolttable.ClassUnreadable
	damaged    = bolttable.ClassDamaged
	refused    = bolttable.OutcomeRefused
	writeFault = bolttable.OutcomeWriteFault
	corruptRow = bolttable.OutcomeCorruptRow
)

// sentinels is every exported sentinel of the core. A unit that exports
// another appends its row from its own test file's init function.
var sentinels = []sentinelRow{
	{"ErrClosed", bolttable.ErrClosed, unreadable, refused},
	{"ErrTxDone", bolttable.ErrTxDone, "", refused},
	{"ErrReentrant", bolttable.ErrReentrant, "", refused},
	{"ErrCommit", bolttable.ErrCommit, unwritable, writeFault},
	{"ErrCommitUnknown", bolttable.ErrCommitUnknown, unwritable, writeFault},
	{"ErrWriteFenced", bolttable.ErrWriteFenced, unwritable, writeFault},
	{"ErrCloseFailed", bolttable.ErrCloseFailed, unreadable, writeFault},
	{"ErrInternal", bolttable.ErrInternal, unreadable, writeFault},
	{"ErrLocked", bolttable.ErrLocked, "", refused},
	{"ErrInvalidFile", bolttable.ErrInvalidFile, damaged, corruptRow},
	{"ErrReadFault", bolttable.ErrReadFault, unreadable, writeFault},
	{"ErrFileRefused", bolttable.ErrFileRefused, unwritable, writeFault},
	{"ErrFormat", bolttable.ErrFormat, bolttable.ClassFormat, refused},
	{"ErrCorrupt", bolttable.ErrCorrupt, damaged, corruptRow},
	{"ErrCallback", bolttable.ErrCallback, "", refused},
	{"ErrConflict", bolttable.ErrConflict, "", refused},
	{"ErrExists", bolttable.ErrExists, "", refused},
	{"ErrNotFound", bolttable.ErrNotFound, "", refused},
	{"ErrNewerBuild", bolttable.ErrNewerBuild, bolttable.ClassNewer, refused},
	{"ErrUpgradeBlocked", bolttable.ErrUpgradeBlocked, bolttable.ClassUpgradeBlocked, refused},
	{"ErrEmptyKey", bolttable.ErrEmptyKey, "", refused},
	{"ErrTooLarge", bolttable.ErrTooLarge, "", refused},
	{"ErrCounterRange", bolttable.ErrCounterRange, "", refused},
	{"ErrMisuse", bolttable.ErrMisuse, "", refused},
	{"ErrSequenceExhausted", bolttable.ErrSequenceExhausted, unwritable, writeFault},
	{"ErrNoOp", bolttable.ErrNoOp, "", refused},
	{"ErrNoSpace", bolttable.ErrNoSpace, "", refused},
}

const fingerprint = "0123456789abcdef"

// typedErrors is one value of each typed error of the core, more where a
// field changes the message. A unit that exports another typed error
// appends its rows from its own test file's init function.
var typedErrors = []typedRow{
	{
		name:  "CorruptError",
		err:   &bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", Key: fingerprint, What: bolttable.CorruptIndexEntry},
		match: bolttable.ErrCorrupt, class: damaged, outcome: corruptRow,
		parts: []string{"app.users.by_email", fingerprint, string(bolttable.CorruptIndexEntry)},
	},
	{
		name:  "CorruptError library record",
		err:   &bolttable.CorruptError{Namespace: "bolttable", Record: bolttable.LibraryStamp, What: bolttable.CorruptRecord},
		match: bolttable.ErrCorrupt, class: damaged, outcome: corruptRow,
		parts: []string{"(bolttable.stamp)", string(bolttable.CorruptRecord)}, absent: []string{"key"},
	},
	{
		name:  "CorruptError journal entry",
		err:   &bolttable.CorruptError{Namespace: "bolttable", Record: bolttable.LibraryJournal, Key: fingerprint, What: bolttable.CorruptRecord},
		match: bolttable.ErrCorrupt, class: damaged, outcome: corruptRow,
		parts: []string{"(bolttable.journal, key " + fingerprint + ")", string(bolttable.CorruptRecord)},
	},
	{
		name:  "CallbackError",
		err:   &bolttable.CallbackError{Kind: bolttable.CallbackCounter, Name: "app.users.weight", Key: fingerprint, Err: errors.New("function text")},
		match: bolttable.ErrCallback, outcome: refused,
		parts: []string{string(bolttable.CallbackCounter), "app.users.weight", fingerprint}, absent: []string{"function text"},
	},
	{
		name:    "PanicError",
		err:     &bolttable.PanicError{Value: "v", Trace: "app.extract /src/app/x.go:12\napp.run /src/app/x.go:30"},
		outcome: refused,
		parts:   []string{"panic at app.extract /src/app/x.go:12"}, absent: []string{"app.run"},
	},
	{
		name:    "PanicError empty trace",
		err:     &bolttable.PanicError{Value: "v"},
		outcome: refused,
		parts:   []string{"panic at "},
	},
	{
		name:  "ConflictError",
		err:   &bolttable.ConflictError{Table: "app.users", Index: "app.users.by_email", Key: fingerprint},
		match: bolttable.ErrConflict, outcome: refused,
		parts: []string{"app.users.by_email", fingerprint},
	},
	{
		name:  "ClosedError",
		err:   &bolttable.ClosedError{Store: "app", Class: unwritable},
		match: bolttable.ErrClosed, class: unreadable, outcome: refused,
		parts: []string{bolttable.ErrClosed.Error(), "store app", "class unwritable"},
	},
	{
		name:  "ClosedError of a ReadDB",
		err:   &bolttable.ClosedError{Class: unreadable},
		match: bolttable.ErrClosed, class: unreadable, outcome: refused,
		parts: []string{bolttable.ErrClosed.Error(), "class unreadable"}, absent: []string{"store"},
	},
}

func TestTypedErrorsMatchTheirSentinels(t *testing.T) {
	for _, c := range typedErrors {
		t.Run(c.name, func(t *testing.T) {
			for _, s := range sentinels {
				if got, want := errors.Is(c.err, s.err), s.err == c.match; got != want {
					t.Errorf("errors.Is(%s, %s) = %v, want %v", c.name, s.name, got, want)
				}
			}
		})
	}
}

func TestErrorMessagesNameTheirLocation(t *testing.T) {
	for _, c := range typedErrors {
		t.Run(c.name, func(t *testing.T) {
			msg := c.err.Error()
			for _, p := range c.parts {
				if !strings.Contains(msg, p) {
					t.Errorf("%q lacks %q", msg, p)
				}
			}
			for _, a := range c.absent {
				if strings.Contains(msg, a) {
					t.Errorf("%q holds %q", msg, a)
				}
			}
		})
	}
}
