package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// outageClassCase is one arm of TestOutageClassTable beyond the catalogue's
// rows; class "" means the error is no outage of the store.
type outageClassCase struct {
	name  string
	err   func(*testing.T) error
	class bolttable.Class
}

// fixed returns a case's error function for an error built without a store.
func fixed(err error) func(*testing.T) error {
	return func(*testing.T) error { return err }
}

var (
	indexCallback         = &bolttable.CallbackError{Kind: bolttable.CallbackIndex, Name: "app.users.by_email"}
	commitUnknownCallback = &bolttable.CallbackError{
		Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Err: fmt.Errorf("read other store: %w", bolttable.ErrCommitUnknown),
	}
	corruptCallback = &bolttable.CallbackError{Kind: bolttable.CallbackCounter, Name: "app.users.count", Err: bolttable.ErrCorrupt}
	newerCallback   = &bolttable.CallbackError{Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Err: bolttable.ErrNewerBuild}
)

// outageClassCases is the arms beyond the catalogue's rows. A unit that
// produces an answer appends its arms from its own test file's init
// function.
var outageClassCases = []outageClassCase{
	{"read fault in a commit", fixed(fmt.Errorf("%w: %w", bolttable.ErrCommit, bolttable.ErrReadFault)), unwritable},
	{"read fault in a commit of unknown outcome", fixed(fmt.Errorf("%w: %w", bolttable.ErrCommitUnknown, bolttable.ErrReadFault)), unwritable},
	{"ErrCommit wrapping ErrFileRefused", fixed(fmt.Errorf("%w: %w", bolttable.ErrCommit, bolttable.ErrFileRefused)), unwritable},
	{"ErrUpgradeBlocked wrapping a callback", fixed(fmt.Errorf("%w: %w", bolttable.ErrUpgradeBlocked, indexCallback)), bolttable.ClassUpgradeBlocked},
	{"closed after an unknown commit", fixed(&bolttable.ClosedError{Store: "app", Class: unwritable}), unreadable},
	{"lease wait ended", fixed(errors.Join(bolttable.ErrLocked, context.DeadlineExceeded)), ""},
	{"callback over ErrCommitUnknown", fixed(commitUnknownCallback), unwritable},
	{"callback over ErrCommitUnknown joined", fixed(errors.Join(errors.New("app"), commitUnknownCallback)), unwritable},
	{"callback over ErrCorrupt", fixed(corruptCallback), damaged},
	{"callback over ErrCorrupt joined", fixed(errors.Join(corruptCallback, errors.New("app"))), damaged},
	{"callback over ErrNewerBuild wrapped", fixed(fmt.Errorf("open: %w", newerCallback)), bolttable.ClassNewer},
	{"callback joined before a staging refusal", fixed(errors.Join(newerCallback, bolttable.ErrUpgradeBlocked)), bolttable.ClassNewer},
	{"callback joined after a staging refusal", fixed(errors.Join(bolttable.ErrUpgradeBlocked, newerCallback)), bolttable.ClassNewer},
	{"callback over the caller's error", fixed(&bolttable.CallbackError{Kind: bolttable.CallbackIndex, Err: errors.New("app")}), ""},
	{"nil", fixed(nil), ""},
	{"caller's own", fixed(errors.New("app")), ""},
	{"caller's wrapped", fixed(fmt.Errorf("validate: %w", errors.New("app"))), ""},
	{"context cancelled", fixed(context.Canceled), ""},
	{"context deadline", fixed(context.DeadlineExceeded), ""},
}

// classOrder is the classes in the order OutageClass tries them, each with
// one sentinel of that class.
var classOrder = []struct {
	class    bolttable.Class
	sentinel error
}{
	{bolttable.ClassNewer, bolttable.ErrNewerBuild},
	{bolttable.ClassUpgradeBlocked, bolttable.ErrUpgradeBlocked},
	{damaged, bolttable.ErrCorrupt},
	{bolttable.ClassFormat, bolttable.ErrFormat},
	{unwritable, bolttable.ErrCommit},
	{unreadable, bolttable.ErrClosed},
}

func TestOutageClassTable(t *testing.T) {
	for _, s := range sentinels {
		assertClass(t, s.name, s.err, s.class)
		assertClass(t, s.name+" wrapped", fmt.Errorf("op: %w", s.err), s.class)
	}
	for _, c := range typedErrors {
		assertClass(t, c.name, c.err, c.class)
	}
	for _, c := range outageClassCases {
		t.Run(c.name, func(t *testing.T) {
			assertClass(t, c.name, c.err(t), c.class)
		})
	}
	t.Run("precedence", func(t *testing.T) {
		for i, first := range classOrder {
			for _, later := range classOrder[i+1:] {
				name := string(first.class) + " before " + string(later.class)
				assertClass(t, name+" joined", errors.Join(later.sentinel, first.sentinel), first.class)
				assertClass(t, name+" wrapped", fmt.Errorf("%w: %w", later.sentinel, first.sentinel), first.class)
			}
		}
	})
	t.Run("Class.Values", func(t *testing.T) {
		want := []string{"newer", "upgrade_blocked", "damaged", "format", "unwritable", "unreadable"}
		if got := bolttable.Class("").Values(); !slices.Equal(got, want) {
			t.Errorf("Class.Values() = %q, want %q", got, want)
		}
	})
}

// assertClass checks OutageClass's answer for err; class "" means no outage.
func assertClass(t *testing.T, name string, err error, class bolttable.Class) {
	t.Helper()
	got, ok := bolttable.OutageClass(err)
	if got != class || ok != (class != "") {
		t.Errorf("%s: OutageClass = (%q, %v), want (%q, %v)", name, got, ok, class, class != "")
	}
}
