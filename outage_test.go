package bolttable_test

import (
	"context"
	"errors"
	"fmt"
	"go/importer"
	"go/token"
	"go/types"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// classOrder is the outage classes in the order OutageClass tries them,
// each with one sentinel of that class.
var classOrder = []struct {
	name     string
	class    string
	sentinel error
}{
	{"ClassNewer", "newer", bolttable.ErrNewerBuild},
	{"ClassUpgradePending", "upgrade_pending", bolttable.ErrUpgradePending},
	{"ClassUpgradeBlocked", "upgrade_blocked", bolttable.ErrUpgradeBlocked},
	{"ClassDamaged", "damaged", bolttable.ErrCorrupt},
	{"ClassFormat", "format", bolttable.ErrFormat},
	{"ClassUnwritable", "unwritable", bolttable.ErrCommit},
	{"ClassUnreadable", "unreadable", bolttable.ErrClosed},
}

func TestOutageClassTable(t *testing.T) {
	t.Run("constants", func(t *testing.T) {
		fset := token.NewFileSet()
		pkg := typeCheck(t, fset, importer.ForCompiler(fset, "source", nil), ".")
		var got []string
		for _, name := range pkg.Scope().Names() {
			if c, ok := pkg.Scope().Lookup(name).(*types.Const); ok && c.Exported() && strings.HasPrefix(name, "Class") {
				got = append(got, name+"="+c.Val().ExactString())
			}
		}
		want := make([]string, 0, len(classOrder))
		for _, c := range classOrder {
			want = append(want, fmt.Sprintf("%s=%q", c.name, c.class))
		}
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("class constants are %v, want %v", got, want)
		}
	})
	t.Run("sentinels", func(t *testing.T) {
		for _, s := range sentinels {
			for form, err := range map[string]error{"alone": s.err, "wrapped": fmt.Errorf("op: %w", s.err)} {
				assertClass(t, s.name+" "+form, err, s.class)
			}
		}
	})
	t.Run("typed errors", func(t *testing.T) {
		want := map[string]string{
			"CorruptError": "damaged", "CallbackError": "", "PanicError": "",
			"ConflictError": "", "RowConflictError": "",
		}
		for name, err := range typedErrors() {
			assertClass(t, name, err, want[name])
		}
		assertClass(t, "absent RowConflictError", &bolttable.RowConflictError{Table: "app.users"}, "")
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
	t.Run("declared function's cause", func(t *testing.T) {
		callback := &bolttable.CallbackError{Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Err: bolttable.ErrNewerBuild}
		cases := []struct {
			name  string
			err   error
			class string
		}{
			{"bare", callback, ""},
			{"wrapped", fmt.Errorf("put: %w", callback), ""},
			{"joined before a staging refusal", errors.Join(callback, bolttable.ErrUpgradeBlocked), "upgrade_blocked"},
			{"joined after a staging refusal", errors.Join(bolttable.ErrUpgradeBlocked, callback), "upgrade_blocked"},
			{"wrapped beside a commit failure", fmt.Errorf("%w: %w", callback, bolttable.ErrCommit), "unwritable"},
			{"wrapped in a staging refusal", fmt.Errorf("%w: %w", bolttable.ErrUpgradeBlocked, callback), "upgrade_blocked"},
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
