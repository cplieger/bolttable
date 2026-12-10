package bolttable_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// twoTables is a refusal over two tables, one with two findings of one
// reason.
var twoTables = []bolttable.TableDifference{
	{Namespace: "app", Table: "app.items", Name: "items", Findings: []bolttable.Finding{
		{Reason: bolttable.FindingCodec, Declaration: "value codec bolttable.json (revision b+j1)"},
		{Reason: bolttable.FindingReserved, Declaration: `member "hold"`},
		{Reason: bolttable.FindingReserved, Declaration: "unique index by_email (revision a)"},
	}},
	{Namespace: "app", Table: "app.users", Name: "users", Findings: []bolttable.Finding{
		{Reason: bolttable.FindingFeature, Declaration: "section zz"},
	}},
}

func init() {
	typedErrors = append(typedErrors,
		typedRow{
			name:  "ContractError",
			err:   &bolttable.ContractError{Tables: twoTables, StoredBuild: "v1.4.0"},
			match: bolttable.ErrNewerBuild, class: bolttable.ClassNewer, outcome: refused,
			parts: []string{
				bolttable.ErrNewerBuild.Error(), "app.items (codec, reserved)", "app.users (feature)", `stored build "v1.4.0"`,
			},
			absent: []string{"reserved, reserved"},
		},
		typedRow{
			name:  "ContractError over a callback",
			err:   bolttable.ContractErrorWithCause(twoTables[:1], "v1", &bolttable.CallbackError{Kind: bolttable.CallbackConvert, Name: "app.items.to_b", Err: errors.New("function text")}),
			match: bolttable.ErrNewerBuild, class: bolttable.ClassNewer, outcome: refused,
			parts: []string{"app.items"}, absent: []string{"function text", "app.items.to_b"},
		},
	)
	outageClassCases = append(outageClassCases,
		outageClassCase{"contract refusal over a callback over ErrCommitUnknown", fixed(bolttable.ContractErrorWithCause(twoTables, "v1", commitUnknownCallback)), bolttable.ClassNewer},
		outageClassCase{"contract refusal over a callback over ErrCorrupt", fixed(bolttable.ContractErrorWithCause(twoTables, "v1", corruptCallback)), bolttable.ClassNewer},
	)
	diagnosticsCases = append(diagnosticsCases, diagnosticsCase{"contract refusal", func(t *testing.T) ([]error, []string) {
		pe := markedPanic()
		cb := &bolttable.CallbackError{Kind: bolttable.CallbackConvert, Name: "app.items.to_b", Err: pe}
		err := bolttable.ContractErrorWithCause(twoTables, "v1", cb)
		if got, ok := errors.AsType[*bolttable.PanicError](err); !ok || got != pe {
			t.Error("the ContractError does not reach the callback's panic")
		}
		return []error{err, fmt.Errorf("open: %w", err)}, nil
	}})
}

func TestContractErrorUnwrap(t *testing.T) {
	plain := &bolttable.ContractError{Tables: twoTables, StoredBuild: "v1"}
	if u := plain.Unwrap(); u != nil {
		t.Errorf("Unwrap() = %#v with no callback finding, want nil", u)
	}
	if _, ok := errors.AsType[*bolttable.CallbackError](plain); ok {
		t.Error("errors.As finds a *CallbackError in a refusal with no callback finding")
	}
	cb := &bolttable.CallbackError{Kind: bolttable.CallbackConvert, Name: "app.items.to_b", Err: errors.New("app")}
	withCause := bolttable.ContractErrorWithCause(twoTables, "v1", cb)
	if got, ok := errors.AsType[*bolttable.CallbackError](withCause); !ok || got != cb {
		t.Errorf("errors.As = %v, %v, want the callback's *CallbackError", got, ok)
	}
	if errors.Is(withCause, bolttable.ErrWriteFenced) || !errors.Is(withCause, bolttable.ErrCallback) {
		t.Error("a callback refusal matches ErrWriteFenced or misses ErrCallback")
	}
}

func TestContractErrorEmptyBuild(t *testing.T) {
	msg := (&bolttable.ContractError{Tables: twoTables[1:]}).Error()
	if !strings.Contains(msg, `stored build ""`) {
		t.Errorf("%q does not name the empty stored build", msg)
	}
}

func TestFindingReasonValues(t *testing.T) {
	want := map[bolttable.FindingReason]string{
		bolttable.FindingFeature: "feature", bolttable.FindingDescriptorFormat: "descriptor-format",
		bolttable.FindingCodec: "codec", bolttable.FindingMemberKind: "member-kind",
		bolttable.FindingDescriptor: "descriptor", bolttable.FindingConstraint: "constraint",
		bolttable.FindingReserved: "reserved", bolttable.FindingClearBlocked: "clear-blocked",
		bolttable.FindingCallback: "callback", bolttable.FindingPendingReset: "pending-reset",
		bolttable.FindingSealed: "sealed",
	}
	for r, s := range want {
		if string(r) != s {
			t.Errorf("FindingReason %q, want %q", r, s)
		}
	}
}
