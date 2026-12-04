package bolttable

import (
	"errors"
	"strings"
)

var (
	// ErrClosed reports a call on a closed handle, on a handle that is being
	// swapped, or on a pinned handle after its release. It matches only
	// itself, never ErrCommit, ErrCommitUnknown or ErrWriteFenced: the
	// failure that closed a handle is named in the message, never wrapped. A
	// writer on its own schedule reads it as a skipped write, not a storage
	// fault.
	ErrClosed = errors.New("bolttable: closed")

	// ErrTxDone reports a transaction used after the function it was passed
	// to returned, or passed to a call of another open.
	ErrTxDone = errors.New("bolttable: transaction has ended")

	// ErrNestedTx reports a transaction begun with a context that carries a
	// transaction of the same open.
	ErrNestedTx = errors.New("bolttable: transaction started inside a transaction of the same file")

	// ErrReentrant reports a call that would wait for the transaction or
	// callback it runs in.
	ErrReentrant = errors.New("bolttable: call would wait for the transaction or callback it runs in")

	// ErrCommit wraps a failure to begin or commit a write transaction before
	// its meta write, or of a record the commit writes first (then matching
	// ErrFileRefused too). Nothing of the transaction is visible and the next
	// commit may succeed. A page write keeps its *os.PathError and a page
	// sync its syscall.Errno. A memory fault reading a page joins
	// ErrInvalidFile, and a failed remap fences the open and joins
	// ErrWriteFenced. It never matches ErrCommitUnknown.
	ErrCommit = errors.New("bolttable: commit failed")

	// ErrCommitUnknown reports a commit that failed at or after its meta
	// write, so it may be visible and may be durable. Its after-commit
	// functions never run, the open is fenced, and the write is never
	// replayed: an insert under it is retried only under a durable key. It
	// never matches ErrCommit.
	ErrCommitUnknown = errors.New("bolttable: commit outcome unknown")

	// ErrWriteFenced reports an open that refuses writes after a commit whose
	// outcome on disk is unknown, or after the engine lost its mapping, until
	// it is reopened. It never matches ErrClosed, ErrCommit or
	// ErrCommitUnknown; only the answers of the commit that lost the mapping
	// match ErrCommit too.
	ErrWriteFenced = errors.New("bolttable: writes fenced after a storage failure")

	// ErrCorrupt matches a *CorruptError.
	ErrCorrupt = errors.New("bolttable: stored data is corrupt")

	// ErrCallback matches a *CallbackError.
	ErrCallback = errors.New("bolttable: declared function failed")

	// ErrConflict matches a *ConflictError: the write would give a unique
	// index key a second row.
	ErrConflict = errors.New("bolttable: unique index conflict")

	// ErrExists matches a *RowConflictError of an insert that found a row.
	ErrExists = errors.New("bolttable: row exists")

	// ErrNotFound matches a *RowConflictError of an update of an existing
	// row that found none.
	ErrNotFound = errors.New("bolttable: row not found")

	// ErrEmptyKey reports an encoded row key, or a unique index key, of zero
	// bytes, which the engine cannot store.
	ErrEmptyKey = errors.New("bolttable: empty key")

	// ErrTooLarge reports a key or value over a limit: the engine's 32,768
	// bytes for any key a write stores, the engine's value limit, or a
	// table's own value limit.
	ErrTooLarge = errors.New("bolttable: key or value too large")

	// ErrCounterRange reports a counter whose total would leave the int64
	// range.
	ErrCounterRange = errors.New("bolttable: counter total out of range")

	// ErrMisuse reports a call the API's contract forbids, an invalid
	// declaration or invalid options. The message names the rule and the
	// field or declaration.
	ErrMisuse = errors.New("bolttable: invalid call")

	// ErrCloseFailed reports a close that did not complete: the engine's
	// close, or the close's final transaction, failed. The handle is closed
	// all the same, and the next open treats the stop as unclean.
	ErrCloseFailed = errors.New("bolttable: close did not complete")

	// ErrInternal reports a defect of this library, such as an engine error
	// its own structure prevents that reached the boundary anyway. The
	// message keeps the engine's text. A caller treats it as an outage and
	// reports it upstream; it is never the caller's own error.
	ErrInternal = errors.New("bolttable: internal error")
)

var (
	// ErrLocked reports a store path another holder has: the exclusive lease
	// on its lock file, or the engine lock on its data file. When a wait's
	// context ends while the lease is held, the error matches the context's
	// error too.
	ErrLocked = errors.New("bolttable: store is locked by another holder")

	// ErrInvalidFile reports a data file whose bytes the engine cannot use
	// safely: at open, an empty file, meta pages that fail their checks, a
	// length shorter than the meta records or a freelist the engine would
	// misread, with the file left as it was; in a transaction, a memory
	// fault while the engine reads a page.
	ErrInvalidFile = errors.New("bolttable: not a valid store file")

	// ErrFileRefused reports a lock file, private directory, data path or
	// outside record the store refuses, or a directory sync that failed.
	ErrFileRefused = errors.New("bolttable: store file refused")

	// ErrFormat reports a file that is not of this module's layout, or one
	// created under another schema name.
	ErrFormat = errors.New("bolttable: file has another layout or schema")

	// ErrNewerBuild reports a call refused on a table whose stored contract
	// this build does not meet: a write to, or a cascade into, a fenced
	// table, or a read of an unreadable one. The refusal names each reason.
	ErrNewerBuild = errors.New("bolttable: build does not meet the table's stored contract")

	// ErrIndexQuarantined reports that a unique index could not be built over
	// the stored rows and is not published. It is never ErrNotFound: a
	// caller reports a store fault, never "no row".
	ErrIndexQuarantined = errors.New("bolttable: unique index quarantined")

	// ErrClearStale reports that a run-time clear named a table generation
	// the table no longer has. The caller reads the table again and decides
	// afresh; retrying with the same generations never succeeds.
	ErrClearStale = errors.New("bolttable: clear names a stale table generation")

	// ErrUpgrade reports an upgrade at open that failed for a storage reason:
	// too little space, an I/O error, a copy that could not be written, or a
	// failed commit. The live tables are unchanged, and a retry may succeed.
	ErrUpgrade = errors.New("bolttable: upgrade failed")

	// ErrUpgradeBlocked reports declarations that cannot be applied to this
	// file as they stand. A retry fails the same way until the build or the
	// file changes.
	ErrUpgradeBlocked = errors.New("bolttable: upgrade blocked by the declarations")

	// ErrUpgradePending answers a read, in a read-only or inspecting open, of
	// a table or structure the build's open would change before serving it.
	ErrUpgradePending = errors.New("bolttable: upgrade pending")

	// ErrSequenceExhausted reports a table whose sequence is at its maximum,
	// or a file whose commit stamp is.
	ErrSequenceExhausted = errors.New("bolttable: sequence exhausted")

	// ErrNoOp reports a call that needs its transaction's operation (its
	// time and retention), made in a transaction bound to none, and a write
	// to, or a step, Current or Next over, an age-enabled retention table
	// (not NoAge) whose bound Op has no Keep entry for it.
	ErrNoOp = errors.New("bolttable: no Op bound to the transaction")

	// ErrFloorsUnknown reports that new IDs, named values and stamps are
	// refused until trusted floors are supplied.
	ErrFloorsUnknown = errors.New("bolttable: new IDs refused until trusted floors are supplied")

	// ErrBackupAlias reports a backup destination that is the store's data
	// file, a hard link to it, its lock file, a path inside a store's private
	// directory, or a path whose lease another holder has.
	ErrBackupAlias = errors.New("bolttable: backup destination aliases the store")

	// ErrNoSpace reports that the filesystem holding the store lacks the
	// bytes an operation needs.
	ErrNoSpace = errors.New("bolttable: not enough free space")

	// ErrDrift reports that verification found drift it did not repair.
	ErrDrift = errors.New("bolttable: derived state disagrees with its rows")

	// ErrClearUnacknowledged reports that OnClear returned nil without
	// acknowledging every entry its clear wrote.
	ErrClearUnacknowledged = errors.New("bolttable: clear clean-up left entries unacknowledged")
)

// CorruptError reports stored bytes that do not decode, or a derived
// structure that contradicts its rows. It matches ErrCorrupt. It carries no
// stored bytes and wraps no codec error.
type CorruptError struct {
	Namespace string      // namespace name; "bolttable" for the library's own records
	Table     string      // table name; empty for a namespace or library record
	Index     string      // the index, counter or grouped counter; empty for a row
	Key       string      // fingerprint of the stored key; empty when no key applies
	What      CorruptWhat // which fault was found; never data
}

// Error names the fault, the structure and the key's fingerprint.
func (e *CorruptError) Error() string {
	return ErrCorrupt.Error() + ": " + string(e.What) + location(qualified(e.Namespace, e.Table, e.Index), e.Key)
}

// Is reports whether target is ErrCorrupt.
func (*CorruptError) Is(target error) bool { return target == ErrCorrupt }

// CorruptWhat names the fault a *CorruptError found. Its only values are
// the Corrupt constants of this package; an app may switch on them.
type CorruptWhat string

// The faults a *CorruptError names.
const (
	CorruptRowValue      CorruptWhat = "row does not decode"
	CorruptRowKey        CorruptWhat = "row key does not parse"
	CorruptIndexEntry    CorruptWhat = "index entry does not split"
	CorruptIndexRowKey   CorruptWhat = "index entry names a row key that does not parse"
	CorruptIndexDangling CorruptWhat = "index entry names a row that is not stored"
	CorruptIndexStale    CorruptWhat = "index entry names a row that does not produce it"
	CorruptTotal         CorruptWhat = "counter total does not decode"
	CorruptRecord        CorruptWhat = "library record does not decode"
	CorruptMissing       CorruptWhat = "recorded structure is missing"
	CorruptManifest      CorruptWhat = "manifest does not decode"
	CorruptLog           CorruptWhat = "change log is damaged"
	CorruptDerived       CorruptWhat = "derived structure disagrees with its rows"
	CorruptPayload       CorruptWhat = "blob payload does not match its header"
)

// CallbackKind names the kind of declared function a *CallbackError
// reports. Every package of the module reports its declared functions'
// failures through *CallbackError with one of these kinds.
type CallbackKind string

// The kinds of declared function.
const (
	CallbackIndex     CallbackKind = "index"     // an index's entries
	CallbackCounter   CallbackKind = "counter"   // a counter's weight
	CallbackGroup     CallbackKind = "group"     // a grouped counter's memberships
	CallbackLease     CallbackKind = "lease"     // a lease's times
	CallbackRetention CallbackKind = "retention" // a retention's start
	CallbackExpire    CallbackKind = "expire"    // an expiry or warning hook
	CallbackOwner     CallbackKind = "owner"     // a cascade's owner
	CallbackTag       CallbackKind = "tag"       // a change feed's tag function
	CallbackParents   CallbackKind = "parents"   // a change feed's parents function
	CallbackCheck     CallbackKind = "check"     // a declared check
	CallbackConvert   CallbackKind = "convert"   // a declared conversion
	CallbackOpen      CallbackKind = "open"      // an open hook
)

// CallbackError reports a declared function that returned an error or
// panicked. It matches ErrCallback and unwraps to Err. Outside this package
// it is built with keyed fields.
type CallbackError struct {
	Kind CallbackKind // the kind of function
	Name string       // the declaration's qualified name
	Key  string       // fingerprint of the row's key; empty for a check
	Err  error        // the function's error, or a *PanicError; never formatted by the library
	// recovered is the PanicError.Error of a panic the library recovered
	// from the function; empty for an error the function returned.
	recovered string
}

// Error names the kind, the declaration, the key's fingerprint and, for a
// panic the library recovered, the panic's location. It never formats or
// inspects Err, which may quote stored data.
func (e *CallbackError) Error() string {
	msg := ErrCallback.Error() + ": " + string(e.Kind) + " " + e.Name + location("", e.Key)
	if e.recovered != "" {
		msg += ": " + e.recovered
	}
	return msg
}

// Is reports whether target is ErrCallback.
func (*CallbackError) Is(target error) bool { return target == ErrCallback }

// Unwrap returns Err.
func (e *CallbackError) Unwrap() error { return e.Err }

// PanicError holds a value recovered from a panic in a function the library
// called. The library never formats Value or Stack into a message or a log
// line, since both may hold data the function read; they are for the app.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type PanicError struct {
	Value any
	Stack []byte // the panicking goroutine's stack (runtime/debug.Stack)
	// Trace is the panicking goroutine's frames from the panic site
	// outward, one "function file:line" line per frame with no argument
	// values. Library log lines carry it.
	Trace string
}

// Error returns "panic at " followed by Trace's first line. It never
// formats Value.
func (e *PanicError) Error() string {
	site, _, _ := strings.Cut(e.Trace, "\n")
	if site == "" {
		return "panic"
	}
	return "panic at " + site
}

// Goexit is the Value of the *PanicError the library answers when a
// function it called ended its goroutine through runtime.Goexit, which
// recover cannot see. Compare with pe.Value == bolttable.Goexit{}.
type Goexit struct{}

// ConflictError names the unique index a write collided on. It matches
// ErrConflict. The holder row is stored; the refused write left no trace and
// the transaction stays usable.
type ConflictError struct {
	Table string // qualified table name
	Index string // qualified index name
	Key   string // fingerprint of the row that already holds the index key
}

// Error names the index and the holder row's fingerprint.
func (e *ConflictError) Error() string {
	return ErrConflict.Error() + location(e.Index, e.Key)
}

// Is reports whether target is ErrConflict.
func (*ConflictError) Is(target error) bool { return target == ErrConflict }

// RowConflictError is the answer of an insert over a stored row and of an
// update of an absent one. It matches ErrExists when Exists is true,
// ErrNotFound otherwise.
type RowConflictError struct {
	Table  string // qualified table name
	Key    string // fingerprint of the key
	Exists bool
}

// Error names the answer, the table and the key's fingerprint.
func (e *RowConflictError) Error() string {
	return e.sentinel().Error() + location(e.Table, e.Key)
}

// Is reports whether target is ErrExists (Exists true) or ErrNotFound.
func (e *RowConflictError) Is(target error) bool { return target == e.sentinel() }

func (e *RowConflictError) sentinel() error {
	if e.Exists {
		return ErrExists
	}
	return ErrNotFound
}

// qualified joins the non-empty names with dots.
func qualified(names ...string) string {
	parts := make([]string, 0, len(names))
	for _, n := range names {
		if n != "" {
			parts = append(parts, n)
		}
	}
	return strings.Join(parts, ".")
}

// location formats " (name, key fp)" for a message, leaving out what is
// empty.
func location(name, key string) string {
	parts := make([]string, 0, 2)
	if name != "" {
		parts = append(parts, name)
	}
	if key != "" {
		parts = append(parts, "key "+key)
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}
