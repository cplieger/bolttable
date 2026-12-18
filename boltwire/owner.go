package boltwire

import (
	"reflect"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpwire"
)

// Owner answers the core's errors as httpwire owner entries, built fresh
// on each call. A row whose handler calls the core lists it in its Owners.
// outcome_unknown means the write may have run, so read its result before
// sending it again. store_unavailable carries a StoreUnavailable detail.
// The programming errors and faults with no outage class answer
// internal_error. Its class and refusal codes are NoEffect, so a handler
// returns a core error unchanged only from its first write; after a write
// has committed, it answers its own code.
func Owner() *httpwire.Owner {
	o := &httpwire.Owner{
		Name:      "bolttable",
		Sentinels: map[string]error{},
		Types:     map[string]reflect.Type{},
		Outside:   map[string]string{},
		Through:   map[string]string{},
	}
	for _, s := range coded {
		o.Sentinels[s.name] = s.err
		o.Codes = append(o.Codes, httpwire.OwnerCode{Err: s.err, Code: s.code, Answer: s.answer})
	}
	for _, s := range outside {
		o.Sentinels[s.name] = s.err
		o.Outside[s.name] = s.why
	}
	for _, t := range through {
		o.Types[t.typ.Elem().Name()] = t.typ
		o.Through[t.typ.Elem().Name()] = t.why
	}
	return o
}

// coded is every sentinel with a code, in the order httpwire matches them.
// ErrNewerBuild leads so an open's *ContractError that unwraps to a staging
// callback's error answers newer, as OutageClass classes it; ErrCallback
// follows so a declared function's error answers callback even when it
// wraps a classed sentinel; ErrCommitUnknown precedes the classes, since an
// unknown commit's error can also match one. The classed sentinels follow
// in OutageClass's order, ahead of the refusals, because ErrUpgrade can
// wrap ErrNoSpace's *SpaceError.
var coded = []struct {
	err    error
	answer func(error, time.Time) *httpwire.Error
	name   string
	code   errcode.Code
}{
	{name: "ErrNewerBuild", err: bolttable.ErrNewerBuild, code: classCode(bolttable.ClassNewer)},
	{name: "ErrCallback", err: bolttable.ErrCallback, code: codeCallback},
	{name: "ErrCommitUnknown", err: bolttable.ErrCommitUnknown, code: httpwire.CodeOutcomeUnknown},
	{name: "ErrUpgradeBlocked", err: bolttable.ErrUpgradeBlocked, code: classCode(bolttable.ClassUpgradeBlocked)},
	{name: "ErrInvalidFile", err: bolttable.ErrInvalidFile, code: classCode(bolttable.ClassDamaged)},
	{name: "ErrCorrupt", err: bolttable.ErrCorrupt, code: classCode(bolttable.ClassDamaged)},
	{name: "ErrFormat", err: bolttable.ErrFormat, code: classCode(bolttable.ClassFormat)},
	{name: "ErrCommit", err: bolttable.ErrCommit, code: classCode(bolttable.ClassUnwritable)},
	{name: "ErrWriteFenced", err: bolttable.ErrWriteFenced, code: classCode(bolttable.ClassUnwritable)},
	{name: "ErrFileRefused", err: bolttable.ErrFileRefused, code: classCode(bolttable.ClassUnwritable)},
	{name: "ErrSequenceExhausted", err: bolttable.ErrSequenceExhausted, code: classCode(bolttable.ClassUnwritable)},
	{name: "ErrUpgrade", err: bolttable.ErrUpgrade, code: classCode(bolttable.ClassUnwritable)},
	// ErrClosed leads its class, so a closed store answers store_unavailable.
	{name: "ErrClosed", err: bolttable.ErrClosed, code: httpwire.CodeStoreUnavailable, answer: storeUnavailable},
	{name: "ErrReadFault", err: bolttable.ErrReadFault, code: classCode(bolttable.ClassUnreadable)},
	{name: "ErrCloseFailed", err: bolttable.ErrCloseFailed, code: classCode(bolttable.ClassUnreadable)},
	{name: "ErrInternal", err: bolttable.ErrInternal, code: classCode(bolttable.ClassUnreadable)},
	{name: "ErrNotFound", err: bolttable.ErrNotFound, code: httpwire.CodeNotFound},
	{name: "ErrConflict", err: bolttable.ErrConflict, code: codeConflict},
	{name: "ErrExists", err: bolttable.ErrExists, code: codeExists},
	{name: "ErrLocked", err: bolttable.ErrLocked, code: codeLocked},
	{name: "ErrNoSpace", err: bolttable.ErrNoSpace, code: codeNoSpace},
	{name: "ErrUpgradePending", err: bolttable.ErrUpgradePending, code: codeUpgradePending},
}

// outside is every sentinel with no class that only a handler defect
// reaches, so it answers internal_error.
var outside = []struct {
	err       error
	name, why string
}{
	{bolttable.ErrTxDone, "ErrTxDone", "a transaction used after its function returned is a handler defect"},
	{bolttable.ErrReentrant, "ErrReentrant", "a call refused inside its own transaction or callback is a handler defect"},
	{bolttable.ErrMisuse, "ErrMisuse", "a call the API's contract forbids is a handler defect"},
	{bolttable.ErrEmptyKey, "ErrEmptyKey", "a handler stores only keys it checked, so an empty one is its defect"},
	{bolttable.ErrTooLarge, "ErrTooLarge", "a handler stores only keys and values it bounded, so one over a limit is its defect"},
	{bolttable.ErrCounterRange, "ErrCounterRange", "a counter leaving the int64 range is a fault of the weights the app declared"},
	{bolttable.ErrNoOp, "ErrNoOp", "a write that needs an Op without one bound is a handler defect"},
	{bolttable.ErrClearUnacknowledged, "ErrClearUnacknowledged", "a transaction that clears a table acknowledges the entries its clear wrote, so one left pending is a handler defect"},
}

// through is every exported error type, each answered through the
// sentinels it matches or wraps.
var through = []struct {
	typ reflect.Type
	why string
}{
	{reflect.TypeFor[*bolttable.CallbackError](), "matches ErrCallback"},
	{reflect.TypeFor[*bolttable.ClearRefusedError](), "matches ErrNewerBuild: each block is a contract another build stored"},
	{reflect.TypeFor[*bolttable.ClosedError](), "matches ErrClosed, whose entry reads its facts"},
	{reflect.TypeFor[*bolttable.ConflictError](), "matches ErrConflict"},
	{reflect.TypeFor[*bolttable.ContractError](), "matches ErrNewerBuild"},
	{reflect.TypeFor[*bolttable.CorruptError](), "matches ErrCorrupt"},
	{reflect.TypeFor[*bolttable.DrainError](), "wraps only the context's error, so it answers as that error does"},
	{reflect.TypeFor[*bolttable.FileError](), "matches ErrFileRefused"},
	{reflect.TypeFor[*bolttable.LayoutError](), "matches ErrNewerBuild"},
	{reflect.TypeFor[*bolttable.PanicError](), "reaches a row only under or beside another answer, a *CallbackError, a commit sentinel, an ended context's error or a Goexit's own *PanicError, which answers it"},
	{reflect.TypeFor[*bolttable.SpaceError](), "matches ErrNoSpace"},
	{reflect.TypeFor[*bolttable.WriteFenceError](), "matches ErrWriteFenced"},
}
