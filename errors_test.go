package bolttable_test

import (
	"encoding/hex"
	"errors"
	"fmt"
	"go/importer"
	"go/token"
	"go/types"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	bolterrors "go.etcd.io/bbolt/errors"
)

// sentinels is every sentinel of the core with the outage class OutageClass
// answers for it, "" for the rows whose class is none.
var sentinels = []struct {
	name  string
	err   error
	class string
}{
	{"ErrClosed", bolttable.ErrClosed, "unreadable"},
	{"ErrTxDone", bolttable.ErrTxDone, ""},
	{"ErrNestedTx", bolttable.ErrNestedTx, ""},
	{"ErrReentrant", bolttable.ErrReentrant, ""},
	{"ErrCommit", bolttable.ErrCommit, "unwritable"},
	{"ErrCommitUnknown", bolttable.ErrCommitUnknown, "unwritable"},
	{"ErrWriteFenced", bolttable.ErrWriteFenced, "unwritable"},
	{"ErrCloseFailed", bolttable.ErrCloseFailed, "unreadable"},
	{"ErrInternal", bolttable.ErrInternal, "unreadable"},
	{"ErrLocked", bolttable.ErrLocked, ""},
	{"ErrInvalidFile", bolttable.ErrInvalidFile, "damaged"},
	{"ErrFileRefused", bolttable.ErrFileRefused, "unwritable"},
	{"ErrFormat", bolttable.ErrFormat, "format"},
	{"ErrCorrupt", bolttable.ErrCorrupt, "damaged"},
	{"ErrCallback", bolttable.ErrCallback, ""},
	{"ErrConflict", bolttable.ErrConflict, ""},
	{"ErrExists", bolttable.ErrExists, ""},
	{"ErrNotFound", bolttable.ErrNotFound, ""},
	{"ErrNewerBuild", bolttable.ErrNewerBuild, "newer"},
	{"ErrIndexQuarantined", bolttable.ErrIndexQuarantined, "upgrade_blocked"},
	{"ErrClearStale", bolttable.ErrClearStale, ""},
	{"ErrUpgradeBlocked", bolttable.ErrUpgradeBlocked, "upgrade_blocked"},
	{"ErrUpgrade", bolttable.ErrUpgrade, "unwritable"},
	{"ErrUpgradePending", bolttable.ErrUpgradePending, "upgrade_pending"},
	{"ErrEmptyKey", bolttable.ErrEmptyKey, ""},
	{"ErrTooLarge", bolttable.ErrTooLarge, ""},
	{"ErrCounterRange", bolttable.ErrCounterRange, ""},
	{"ErrMisuse", bolttable.ErrMisuse, ""},
	{"ErrSequenceExhausted", bolttable.ErrSequenceExhausted, "unwritable"},
	{"ErrNoOp", bolttable.ErrNoOp, ""},
	{"ErrFloorsUnknown", bolttable.ErrFloorsUnknown, "unwritable"},
	{"ErrBackupAlias", bolttable.ErrBackupAlias, ""},
	{"ErrNoSpace", bolttable.ErrNoSpace, ""},
	{"ErrDrift", bolttable.ErrDrift, ""},
	{"ErrClearUnacknowledged", bolttable.ErrClearUnacknowledged, ""},
}

// engineSentinels is every exported sentinel of go.etcd.io/bbolt/errors;
// TestNoEngineErrorInAnyChain keeps it equal to the package's own list.
var engineSentinels = map[string]error{
	"ErrDatabaseNotOpen":    bolterrors.ErrDatabaseNotOpen,
	"ErrInvalid":            bolterrors.ErrInvalid,
	"ErrInvalidMapping":     bolterrors.ErrInvalidMapping,
	"ErrVersionMismatch":    bolterrors.ErrVersionMismatch,
	"ErrChecksum":           bolterrors.ErrChecksum,
	"ErrTimeout":            bolterrors.ErrTimeout,
	"ErrTxNotWritable":      bolterrors.ErrTxNotWritable,
	"ErrTxClosed":           bolterrors.ErrTxClosed,
	"ErrDatabaseReadOnly":   bolterrors.ErrDatabaseReadOnly,
	"ErrFreePagesNotLoaded": bolterrors.ErrFreePagesNotLoaded,
	"ErrBucketNotFound":     bolterrors.ErrBucketNotFound,
	"ErrBucketExists":       bolterrors.ErrBucketExists,
	"ErrBucketNameRequired": bolterrors.ErrBucketNameRequired,
	"ErrKeyRequired":        bolterrors.ErrKeyRequired,
	"ErrKeyTooLarge":        bolterrors.ErrKeyTooLarge,
	"ErrValueTooLarge":      bolterrors.ErrValueTooLarge,
	"ErrMaxSizeReached":     bolterrors.ErrMaxSizeReached,
	"ErrIncompatibleValue":  bolterrors.ErrIncompatibleValue,
	"ErrSameBuckets":        bolterrors.ErrSameBuckets,
	"ErrDifferentDB":        bolterrors.ErrDifferentDB,
}

const fingerprint = "0123456789abcdef"

// typedErrors is one value of each typed error of the core.
func typedErrors() map[string]error {
	return map[string]error{
		"CorruptError": &bolttable.CorruptError{
			Namespace: "app", Table: "users", Index: "by_email", Key: fingerprint, What: bolttable.CorruptIndexEntry,
		},
		"CallbackError": &bolttable.CallbackError{
			Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Key: fingerprint, Err: errors.New("app"),
		},
		"PanicError":       &bolttable.PanicError{Value: "v", Trace: "app.extract /src/app/x.go:12"},
		"ConflictError":    &bolttable.ConflictError{Table: "app.users", Index: "app.users.by_email", Key: fingerprint},
		"RowConflictError": &bolttable.RowConflictError{Table: "app.users", Key: fingerprint, Exists: true},
	}
}

// exportedErrorVars lists the exported package-level variables of type
// error that pkg declares.
func exportedErrorVars(pkg *types.Package) []string {
	errType := types.Universe.Lookup("error").Type()
	var names []string
	for _, name := range pkg.Scope().Names() {
		if v, ok := pkg.Scope().Lookup(name).(*types.Var); ok && v.Exported() && types.Identical(v.Type(), errType) {
			names = append(names, name)
		}
	}
	return names
}

func TestSentinelCensus(t *testing.T) {
	fset := token.NewFileSet()
	got := exportedErrorVars(typeCheck(t, fset, importer.ForCompiler(fset, "source", nil), "."))
	want := make([]string, 0, len(sentinels))
	for _, s := range sentinels {
		want = append(want, s.name)
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("the core's sentinels are %v; the sentinels table lists %v", got, want)
	}
}

func TestErrClosedIdentity(t *testing.T) {
	// A closed handle's answer names the failure that closed it through %v.
	answer := fmt.Errorf("%w: %v", bolttable.ErrClosed, bolttable.ErrCommitUnknown)
	for _, s := range sentinels {
		if got, want := errors.Is(answer, s.err), s.err == bolttable.ErrClosed; got != want {
			t.Errorf("errors.Is(closed answer, %s) = %v, want %v", s.name, got, want)
		}
		if s.err != bolttable.ErrClosed && errors.Is(s.err, bolttable.ErrClosed) {
			t.Errorf("%s matches ErrClosed", s.name)
		}
	}
	if errors.Is(answer, bolterrors.ErrDatabaseNotOpen) {
		t.Error("the closed answer matches the engine's ErrDatabaseNotOpen")
	}
	if !strings.Contains(answer.Error(), bolttable.ErrCommitUnknown.Error()) {
		t.Errorf("%q does not name the closing failure", answer)
	}
}

func TestCommitUnknownIsNotErrCommit(t *testing.T) {
	if errors.Is(bolttable.ErrCommitUnknown, bolttable.ErrCommit) {
		t.Error("ErrCommitUnknown matches ErrCommit")
	}
	if errors.Is(bolttable.ErrCommit, bolttable.ErrCommitUnknown) {
		t.Error("ErrCommit matches ErrCommitUnknown")
	}
}

func TestNoEngineErrorInAnyChain(t *testing.T) {
	fset := token.NewFileSet()
	pkg, err := importer.ForCompiler(fset, "source", nil).Import("go.etcd.io/bbolt/errors")
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(engineSentinels))
	for name := range engineSentinels {
		names = append(names, name)
	}
	slices.Sort(names)
	if got := exportedErrorVars(pkg); !slices.Equal(got, names) {
		t.Fatalf("go.etcd.io/bbolt/errors exports %v; the test enumerates %v", got, names)
	}
	answers := typedErrors()
	for _, s := range sentinels {
		answers[s.name] = s.err
	}
	for answer, err := range answers {
		for engine, sentinel := range engineSentinels {
			if errors.Is(err, sentinel) {
				t.Errorf("%s matches the engine's %s", answer, engine)
			}
		}
	}
}

func TestTypedErrorsMatchTheirSentinels(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		match error
	}{
		{"CorruptError", &bolttable.CorruptError{What: bolttable.CorruptRowValue}, bolttable.ErrCorrupt},
		{"CallbackError", &bolttable.CallbackError{Kind: bolttable.CallbackCounter}, bolttable.ErrCallback},
		{"ConflictError", &bolttable.ConflictError{}, bolttable.ErrConflict},
		{"RowConflictError exists", &bolttable.RowConflictError{Exists: true}, bolttable.ErrExists},
		{"RowConflictError absent", &bolttable.RowConflictError{}, bolttable.ErrNotFound},
		{"PanicError", &bolttable.PanicError{}, nil},
	}
	for _, c := range cases {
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
	cases := []struct {
		name  string
		err   error
		parts []string
	}{
		{
			"CorruptError",
			&bolttable.CorruptError{Namespace: "app", Table: "users", Index: "by_email", Key: fingerprint, What: bolttable.CorruptIndexEntry},
			[]string{"app.users.by_email", fingerprint, string(bolttable.CorruptIndexEntry)},
		},
		{
			"CorruptError library record",
			&bolttable.CorruptError{Namespace: "bolttable", What: bolttable.CorruptRecord},
			[]string{"bolttable", string(bolttable.CorruptRecord)},
		},
		{
			"CallbackError",
			&bolttable.CallbackError{Kind: bolttable.CallbackCounter, Name: "app.users.weight", Key: fingerprint, Err: errors.New("app")},
			[]string{string(bolttable.CallbackCounter), "app.users.weight", fingerprint},
		},
		{
			"ConflictError",
			&bolttable.ConflictError{Table: "app.users", Index: "app.users.by_email", Key: fingerprint},
			[]string{"app.users.by_email", fingerprint},
		},
		{
			"RowConflictError exists",
			&bolttable.RowConflictError{Table: "app.users", Key: fingerprint, Exists: true},
			[]string{bolttable.ErrExists.Error(), "app.users", fingerprint},
		},
		{
			"RowConflictError absent",
			&bolttable.RowConflictError{Table: "app.users", Key: fingerprint},
			[]string{bolttable.ErrNotFound.Error(), "app.users", fingerprint},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			msg := c.err.Error()
			for _, p := range c.parts {
				if !strings.Contains(msg, p) {
					t.Errorf("%q lacks %q", msg, p)
				}
			}
		})
	}
}

func TestCallbackDiagnosticsCarryNoValues(t *testing.T) {
	const marker = "stored-row-marker"
	const site = "app.extract /src/app/extract.go:12"
	appErr := errors.New("app")
	pe := &bolttable.PanicError{
		Value: "row " + marker,
		Stack: []byte("app.extract(" + marker + ")"),
		Trace: site + "\nruntime.main /go/src/runtime/proc.go:283",
	}
	probe := &unwrapProbe{}
	answers := map[string]error{
		"returned": &bolttable.CallbackError{
			Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Key: fingerprint,
			Err: fmt.Errorf("old row %s: %w", marker, appErr),
		},
		"panic":          pe,
		"returned panic": &bolttable.CallbackError{Kind: bolttable.CallbackOpen, Name: "app.reload", Err: pe},
		"returned wrapped panic": &bolttable.CallbackError{
			Kind: bolttable.CallbackIndex, Name: "app.users.by_email",
			Err: fmt.Errorf("failed: %w", &bolttable.PanicError{Trace: marker}),
		},
		"returned nil panic": &bolttable.CallbackError{
			Kind: bolttable.CallbackIndex, Name: "app.users.by_email", Err: (*bolttable.PanicError)(nil),
		},
		"returned probe": &bolttable.CallbackError{Kind: bolttable.CallbackCheck, Name: "app.users.check", Err: probe},
	}
	for name, err := range answers {
		t.Run(name, func(t *testing.T) {
			msg := err.Error()
			if strings.Contains(msg, marker) || strings.Contains(msg, hex.EncodeToString([]byte(marker))) {
				t.Errorf("%q holds the stored value", msg)
			}
		})
	}
	if msg := answers["returned panic"].Error(); strings.Contains(msg, site) {
		t.Errorf("%q formats a panic the function returned", msg)
	}
	if probe.calls != 0 {
		t.Errorf("formatting a CallbackError called its error's As or Unwrap %d times", probe.calls)
	}
	if got, want := pe.Error(), "panic at "+site; got != want {
		t.Errorf("PanicError.Error() = %q, want %q", got, want)
	}
	if msg := (&bolttable.PanicError{Value: marker}).Error(); strings.Contains(msg, marker) {
		t.Errorf("a PanicError without a trace answers %q", msg)
	}
	if !errors.Is(answers["returned"], appErr) {
		t.Error("the CallbackError does not reach the function's own error")
	}
	var got *bolttable.PanicError
	if !errors.As(answers["returned panic"], &got) || got.Value != pe.Value {
		t.Error("the CallbackError does not reach the panic's value")
	}
}

// unwrapProbe counts the calls made to its As and Unwrap methods.
type unwrapProbe struct{ calls int }

func (*unwrapProbe) Error() string { return "probe" }

func (p *unwrapProbe) Unwrap() error {
	p.calls++
	return nil
}

func (p *unwrapProbe) As(any) bool {
	p.calls++
	return false
}
