package bolttable

import (
	"slices"
	"strconv"
	"strings"
)

// FindingReason names one way the build fails the stored contract.
type FindingReason string

// The reasons a Finding gives.
const (
	FindingFeature          FindingReason = "feature"           // an unknown feature section is scoped to the table or its namespace
	FindingDescriptorFormat FindingReason = "descriptor-format" // the stored descriptor format is unknown to this build
	FindingCodec            FindingReason = "codec"             // a stored key or value codec the build neither uses nor converts from
	FindingMemberKind       FindingReason = "member-kind"       // a member changed kind under the same value codec revision
	FindingDescriptor       FindingReason = "descriptor"        // the decode pass found a stored member a rewrite would not keep, or a decode error
	FindingConstraint       FindingReason = "constraint"        // a stored constraint the build lacks or declares differently
	FindingReserved         FindingReason = "reserved"          // the build redeclares a reserved identity, member or table ID, or a prefix other than its table's stored one or one a stored table holds
	FindingClearBlocked     FindingReason = "clear-blocked"     // a clear the table needs cannot run over its whole closure
	FindingCallback         FindingReason = "callback"          // a declared function failed in the open's staging or plan pass
	FindingPendingReset     FindingReason = "pending-reset"     // a Retire names a table with unacknowledged clears
	FindingSealed           FindingReason = "sealed"            // the build drops Sealed from a table that holds a row no conversion rewrites at this open
)

// Finding is one difference, with the declaration it names. It is built
// from the stored descriptor's and the build's declarations only.
type Finding struct {
	Reason FindingReason
	// Declaration in SchemaGolden's form: "unique index by_email (revision a)",
	// `member "meta".{}."hold"`, "section expiry",
	// "value codec bolttable.json (revision 3+j1)".
	Declaration string
	// Keys holds up to 8 keyed fingerprints of rows that show the finding,
	// for decode-pass findings; empty otherwise.
	Keys []string
}

// TableDifference is one table the build differs on.
type TableDifference struct {
	Namespace string    // namespace ID
	Table     string    // table ID
	Name      string    // the table's name in this build, or its stored name for a table the build does not declare
	Findings  []Finding // at least one, sorted by Reason, then Declaration
}

// ContractError refuses an open whose build does not meet the stored
// contract of a kept table. errors.Is(err, ErrNewerBuild) holds; class
// newer. It is not a write fence: it never matches ErrWriteFenced.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type ContractError struct {
	Tables      []TableDifference // every changed table, sorted by namespace and table ID
	StoredBuild string            // the library bucket's build record
	cause       *CallbackError    // the first callback finding's error; nil otherwise
}

// Error names each table by its ID with its reasons, and StoredBuild. It
// never formats the cause, which a caller reads through errors.As.
func (e *ContractError) Error() string {
	var b strings.Builder
	b.WriteString(ErrNewerBuild.Error())
	for i, t := range e.Tables {
		if i == 0 {
			b.WriteString(": ")
		} else {
			b.WriteString(", ")
		}
		var reasons []string
		for _, f := range t.Findings {
			if r := string(f.Reason); !slices.Contains(reasons, r) {
				reasons = append(reasons, r)
			}
		}
		b.WriteString(t.Table + " (" + strings.Join(reasons, ", ") + ")")
	}
	b.WriteString("; stored build " + strconv.Quote(e.StoredBuild))
	return b.String()
}

// Is reports whether target is ErrNewerBuild.
func (*ContractError) Is(target error) bool { return target == ErrNewerBuild }

// Unwrap returns the *CallbackError of the first FindingCallback finding,
// and nil for every other refusal.
func (e *ContractError) Unwrap() error {
	if e.cause == nil {
		return nil
	}
	return e.cause
}
