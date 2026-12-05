package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// classOrder is the outage classes in the order OutageClass tries them,
// each with one sentinel of that class.
var classOrder = []struct {
	class    string
	sentinel error
}{
	{"newer", bolttable.ErrNewerBuild},
	{"upgrade_pending", bolttable.ErrUpgradePending},
	{"upgrade_blocked", bolttable.ErrUpgradeBlocked},
	{"damaged", bolttable.ErrCorrupt},
	{"format", bolttable.ErrFormat},
	{"unwritable", bolttable.ErrCommit},
	{"unreadable", bolttable.ErrClosed},
}

func TestOutageClassTable(t *testing.T) {
	t.Run("sentinels", func(t *testing.T) {
		for _, s := range sentinels {
			for form, err := range map[string]error{"alone": s.err, "wrapped": fmt.Errorf("op: %w", s.err)} {
				assertClass(t, s.name+" "+form, err, s.class)
			}
		}
	})
	t.Run("typed errors", func(t *testing.T) {
		want := map[string]string{"CorruptError": "damaged", "CallbackError": "", "PanicError": "", "ConflictError": ""}
		for name, err := range typedErrors() {
			assertClass(t, name, err, want[name])
		}
	})
	t.Run("precedence", func(t *testing.T) {
		for i, first := range classOrder {
			for _, later := range classOrder[i+1:] {
				name := first.class + " before " + later.class
				assertClass(t, name, errors.Join(later.sentinel, first.sentinel), first.class)
				assertClass(t, name+" wrapped", fmt.Errorf("%w: %w", later.sentinel, first.sentinel), first.class)
			}
		}
	})
	t.Run("joined answers", func(t *testing.T) {
		callback := &bolttable.CallbackError{Kind: bolttable.CallbackIndex, Name: "app.users.by_email"}
		cases := []struct {
			name  string
			err   error
			class string
		}{
			{"memory fault in a commit", fmt.Errorf("%w: %w", bolttable.ErrCommit, bolttable.ErrInvalidFile), "damaged"},
			{"failed record in a commit", fmt.Errorf("%w: %w", bolttable.ErrCommit, bolttable.ErrFileRefused), "unwritable"},
			{"declared function in staging", fmt.Errorf("%w: %w", bolttable.ErrUpgradeBlocked, callback), "upgrade_blocked"},
			{"space at open", fmt.Errorf("%w: %w", bolttable.ErrUpgrade, bolttable.ErrNoSpace), "unwritable"},
			{"closed after an unknown commit", fmt.Errorf("%w: %v", bolttable.ErrClosed, bolttable.ErrCommitUnknown), "unreadable"},
			{"lease wait ended", errors.Join(bolttable.ErrLocked, context.DeadlineExceeded), ""},
		}
		for _, c := range cases {
			assertClass(t, c.name, c.err, c.class)
		}
	})
	t.Run("declared function's sentinel", func(t *testing.T) {
		// A declared function's own error that wraps a sentinel of this
		// module answers that sentinel's class, wherever it was read.
		callback := &bolttable.CallbackError{Kind: bolttable.CallbackOpen, Name: "app.reload", Err: bolttable.ErrNewerBuild}
		cases := []struct {
			name  string
			err   error
			class string
		}{
			{"bare", callback, "newer"},
			{"wrapped", fmt.Errorf("open: %w", callback), "newer"},
			{"joined before a staging refusal", errors.Join(callback, bolttable.ErrUpgradeBlocked), "newer"},
			{"joined after a staging refusal", errors.Join(bolttable.ErrUpgradeBlocked, callback), "newer"},
			{"wrapped beside a commit failure", fmt.Errorf("%w: %w", callback, bolttable.ErrCommit), "newer"},
			{"wrapped in a staging refusal", fmt.Errorf("%w: %w", bolttable.ErrUpgradeBlocked, callback), "newer"},
			{"of a later class", &bolttable.CallbackError{Kind: bolttable.CallbackCheck, Err: bolttable.ErrCorrupt}, "damaged"},
		}
		for _, c := range cases {
			assertClass(t, c.name, c.err, c.class)
		}
	})
	t.Run("no outage of the store", func(t *testing.T) {
		for name, err := range map[string]error{
			"nil":               nil,
			"caller's own":      errors.New("app"),
			"caller's wrapped":  fmt.Errorf("validate: %w", errors.New("app")),
			"context cancelled": context.Canceled,
			"context deadline":  context.DeadlineExceeded,
		} {
			assertClass(t, name, err, "")
		}
	})
}

// assertClass checks OutageClass's answer for err; class "" means no outage.
func assertClass(t *testing.T, name string, err error, class string) {
	t.Helper()
	got, ok := bolttable.OutageClass(err)
	if got != class || ok != (class != "") {
		t.Errorf("%s: OutageClass = (%q, %v), want (%q, %v)", name, got, ok, class, class != "")
	}
}
