package bolttable

import (
	"errors"
	"slices"
	"strings"

	"github.com/cplieger/go/slogx"
)

// ErrClosed reports a call on a closed DB or ReadDB, on a Live that is
// closed or draining for a reopen, or on a pinned *DB after its release.
// Every such call answers a *ClosedError, which matches ErrClosed and
// nothing else: the failure that closed the handle is read only through
// Live.Err, never wrapped or formatted, so the call never matches that
// failure's sentinels. A writer that runs on its own schedule reads it
// as a skipped write, never as a storage fault.
var ErrClosed = errors.New("bolttable: closed")

// ErrTxDone reports a Tx or ReadTx used after the function it was
// passed to returned, or passed to a call of another open.
var ErrTxDone = errors.New("bolttable: transaction has ended")

// ErrReentrant reports a call refused inside the transaction or callback it
// runs in: it would wait for it, or begin a second transaction of the same
// handle (View, Update or Batch with a context that carries a transaction of
// the same handle, any open of a Live), or begin a transaction on another file
// that could deadlock with it (inside a read of a writable handle, or a write
// out of path order). Each refusal wraps it with text naming the case ("View
// inside a transaction of the same handle; use tx.Read()", "transaction on
// another file inside a read", "write on another file out of path order").
var ErrReentrant = errors.New("bolttable: call refused inside the transaction or callback it runs in")

// ErrCommit wraps a commit the engine failed before its meta write, so
// nothing of it is visible: the next commit may succeed, unless a fault or
// a panic ended the engine's Commit, which fences the open's writes. It also
// wraps a writable open's failure to make its meta pages durable, any
// failure of Create's first commit, and a panicking rollback of a write-free
// transaction or of a Batch attempt after a failed member. The cause keeps
// its errnos and the engine's texts but no path; a page's memory fault also
// matches ErrReadFault. A failed remap answers ErrCommitUnknown, never this.
var ErrCommit = errors.New("bolttable: commit failed")

// ErrCommitUnknown reports a commit that failed at or after its meta
// write, or whose outcome the meta check cannot read (a failed remap
// among them), so it may be visible and may be durable. Its AfterCommit
// functions never run, the open is fenced, and the library never
// replays the write; a write under it is resent only under a key whose
// record in boltwire's Keyed records store commits with the effect. It
// never matches ErrCommit.
var ErrCommitUnknown = errors.New("bolttable: commit outcome unknown")

// ErrWriteFenced reports an open that refuses writes until it is reopened,
// after a commit whose outcome is unknown, a commit the engine did not
// finish, or a rollback that panicked (WriteFenceError.Cause holds which).
// ErrWriteFenced and a *WriteFenceError never match ErrClosed, ErrCommit or
// ErrCommitUnknown.
var ErrWriteFenced = errors.New("bolttable: writes fenced after a storage failure")

// ErrFormat reports a file that is not a /v2 bolttable file: no library
// bucket, an earlier or foreign layout, or another schema's name.
var ErrFormat = errors.New("bolttable: file has another layout or schema")

// ErrNewerBuild reports a stored contract this build does not meet: a
// table difference that refuses the open (*ContractError), a blocked
// clear (*ClearRefusedError), or a file whose layout is above the
// build's (*LayoutError).
var ErrNewerBuild = errors.New("bolttable: build does not meet the table's stored contract")

// ErrCorrupt matches a *CorruptError.
var ErrCorrupt = errors.New("bolttable: stored data is corrupt")

// ErrCallback matches a *CallbackError.
var ErrCallback = errors.New("bolttable: declared function failed")

// ErrConflict matches a *ConflictError: the write would give a unique
// index key a second row.
var ErrConflict = errors.New("bolttable: unique index conflict")

// ErrExists is the clean refusal of Insert, which found a row. The
// answer wraps it first with the qualified table and the key's
// fingerprint, fmt.Errorf("%w (%s, key %s)", ErrExists, table, fp), and
// callers match it with errors.Is.
var ErrExists = errors.New("bolttable: row exists")

// ErrNotFound is the clean refusal of UpdateExisting, which found no
// row; its answer is wrapped the way ErrExists's is.
var ErrNotFound = errors.New("bolttable: row not found")

// ErrEmptyKey reports an encoded row key, or a unique index key, of
// zero bytes, which the engine cannot store.
var ErrEmptyKey = errors.New("bolttable: empty key")

// ErrTooLarge reports a key or value over a limit: the engine's 32,768
// bytes for any key the write would store, the engine's value limit, or
// a table's MaxValue.
var ErrTooLarge = errors.New("bolttable: key or value too large")

// ErrCounterRange reports a counter whose total would leave the int64
// range.
var ErrCounterRange = errors.New("bolttable: counter total out of range")

// ErrMisuse reports a call the API's contract forbids: a nil value, a
// table, index or counter of another schema, Lookup on a non-unique
// index, a call BeforeCommit may not make, an empty mark, an invalid
// subject, a nil AfterCommit function, Close on a pinned DB, an invalid
// declaration, an invalid Op or a second SetOp, or invalid Options. The
// message names the rule and the field or declaration.
var ErrMisuse = errors.New("bolttable: invalid call")

// ErrCloseFailed reports a close that did not complete: the engine's
// close failed or was never called. The handle is closed all the same,
// and the next open opens the file as any open does.
var ErrCloseFailed = errors.New("bolttable: close did not complete")

// ErrInternal reports a defect of this library: an engine error its own
// structure prevents reached the boundary anyway, or the engine asked
// for its file a second time. The message names the step and keeps the
// engine's errnos and sentinel texts, any other engine text withheld. A
// caller treats it as an outage and reports it upstream; it is never
// the caller's own error.
var ErrInternal = errors.New("bolttable: internal error")

// ErrLocked reports a store path another holder has: the exclusive
// lease on its lock file, or the engine lock on its data file. When the
// context of a wait ends while the lease is held, the error matches the
// context's error too. A lease tried from inside a transaction or
// callback answers it at once, wrapped with text naming that case. After
// a process ends with the store open, a crash for example, Linux may still
// hold the engine lock for a short time; retry after a short delay.
var ErrLocked = errors.New("bolttable: store is locked by another holder")

// ErrInvalidFile reports a data file whose bytes the engine cannot use
// safely. At open: an empty file, meta pages that fail their checks, a
// length shorter than the meta records, or a page the engine would
// misread; the open leaves the file exactly as it found it. At open or in
// a read: an engine panic reading the file that is no memory fault, such
// as on a page of no valid type.
var ErrInvalidFile = errors.New("bolttable: not a valid store file")

// ErrReadFault reports a page of the store file that could not be read. At
// open: a page check read that failed or met a memory fault, which leaves
// the file as it found it, an engine open read that failed or faulted, or
// a memory fault in the open's library reads. Later: a memory fault while
// the engine reads a mapped page, which a read or write answers (a
// mutation's poisons its transaction) and a commit joins under ErrCommit or
// ErrCommitUnknown; the store stays open. A fault while bolttable begins a
// transaction, or in the page walk of a free-page scan, ends the process.
var ErrReadFault = errors.New("bolttable: a page of the store file could not be read")

// ErrFileRefused matches a *FileError.
var ErrFileRefused = errors.New("bolttable: store file refused")

// ErrUpgrade reports an upgrade at open that failed for a storage reason:
// too little space, an I/O error, a copy that could not be written, or a
// commit that failed. Alone, it changed no live table. Joined with
// ErrCommitUnknown, the retirement of an earlier attempt, a staging chunk
// or the commit point may have committed: reopen and read the stored
// contract and PendingResets before retrying.
var ErrUpgrade = errors.New("bolttable: upgrade failed")

// ErrUpgradeBlocked reports declarations that cannot be applied to this
// file as they stand: a staged open would leave an index quarantined, a
// conversion cannot be applied as declared, or the open needs an
// upgrade step this development build lacks. A retry fails the same way
// until the build or the file changes.
var ErrUpgradeBlocked = errors.New("bolttable: upgrade blocked by the declarations")

// ErrUpgradePending answers a read, in a read-only open or in
// Options.Inspect, of a table or structure the build's declaration would
// change before serving it: a table to be cleared or converted, an index or
// counter to be built or rebuilt. A declared table the file does not store
// reads empty.
var ErrUpgradePending = errors.New("bolttable: upgrade pending")

// ErrSequenceExhausted reports a table whose sequence is at its
// maximum, or a file whose commit stamp is.
var ErrSequenceExhausted = errors.New("bolttable: sequence exhausted")

// ErrNoOp reports Stamp, Tx.Clear, or a write to an expiring table, with
// no Op bound to the transaction, or a write to, or a step, Current or
// Next over, a retention table with no Op.Keep entry.
var ErrNoOp = errors.New("bolttable: no Op bound to the transaction")

// ErrNoSpace reports that the filesystem holding the store lacks the
// bytes an operation needs.
var ErrNoSpace = errors.New("bolttable: not enough free space")

// CorruptError reports stored bytes that do not decode, or a derived
// structure that contradicts its rows. It matches ErrCorrupt. Its text and
// every field but Subject carry no stored bytes: a location is the name of
// the build's declaration there, a LibraryRecord, or "[*]" where the build
// declares none.
// Subject holds the row's prefix and stored key and is never formatted. It
// does not wrap the codec's error.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type CorruptError struct {
	Namespace string        // namespace name; "bolttable" for the library's own records
	Table     string        // table name; empty for a namespace or library record
	Record    LibraryRecord // the library record for CorruptRecord; empty otherwise and for the library bucket itself
	Index     string        // the index, counter or grouped counter; empty for a row
	Key       string        // fingerprint of the stored key; empty when no key or no file applies
	Subject   Subject       // the row's key for CorruptRowValue, which Table.Key reads back; never formatted
	What      CorruptWhat   // which fault was found; never data
}

// Error names the fault, the structure and the key's fingerprint.
func (e *CorruptError) Error() string {
	return ErrCorrupt.Error() + ": " + string(e.What) + location(qualified(e.Namespace, e.Table, string(e.Record), e.Index), e.Key)
}

// Is reports whether target is ErrCorrupt.
func (*CorruptError) Is(target error) bool { return target == ErrCorrupt }

// unnamed stands for a stored identity in a diagnostic (error text, an
// exported error or Finding field, a log line) where the build declares
// nothing it matches at that place.
const unnamed = "[*]"

// manifestFault is the CorruptManifest error of the stored namespace nsID
// and, unless tableID is empty, its table tableID, each named as s
// declares it there.
func (s *Schema) manifestFault(nsID, tableID string) *CorruptError {
	ce := &CorruptError{Namespace: unnamed, What: CorruptManifest}
	if ns := s.namespaceOf(nsID); ns != nil {
		ce.Namespace = ns.name
	}
	if tableID != "" {
		ce.Table = unnamed
		if d := s.tableOf(nsID, tableID); d != nil {
			ce.Table = d.name
		}
	}
	return ce
}

// namespaceOf answers the namespace s declares under id, nil for none or
// a nil s.
func (s *Schema) namespaceOf(id string) *Namespace {
	if s == nil {
		return nil
	}
	i := slices.IndexFunc(s.namespaces, func(ns *Namespace) bool { return ns.id == id })
	if i < 0 {
		return nil
	}
	return s.namespaces[i]
}

// tableOf answers the table s declares under id in namespace ns, nil for
// none or a nil s.
func (s *Schema) tableOf(ns, id string) *tableDef {
	if s == nil {
		return nil
	}
	i := slices.IndexFunc(s.tables, func(d *tableDef) bool { return d.ns.id == ns && d.id == id })
	if i < 0 {
		return nil
	}
	return s.tables[i]
}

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
	CorruptPage          CorruptWhat = "page check failed"
)

// LibraryRecord names the record of the library's own bucket that a
// *CorruptError with What CorruptRecord found damaged: the key it is
// stored under. Its only values are the Library constants of this
// package; an app may switch on them.
type LibraryRecord string

// The library records a *CorruptError names.
const (
	LibraryLayout         LibraryRecord = "layout"     // the file's layout
	LibraryFingerprintKey LibraryRecord = "fpkey"      // the key of the file's fingerprints
	LibraryGeneration     LibraryRecord = "generation" // the table generation counter
	LibraryAttempts       LibraryRecord = "attempts"   // the last upgrade attempt issued
	LibraryAttempt        LibraryRecord = "attempt"    // the upgrade attempt in progress
	LibraryStaging        LibraryRecord = "staging"    // the upgrade's staged structures
	LibraryRetired        LibraryRecord = "retired"    // the retired areas awaiting deletion
	LibraryHead           LibraryRecord = "head"       // the change log's head record
	LibraryJournal        LibraryRecord = "journal"    // a reset-journal entry; Key is its key's fingerprint
	LibraryStamp          LibraryRecord = "stamp"      // the last commit stamp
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
	CallbackLease     CallbackKind = "lease"     // Lease.At and WarnAt
	CallbackRetention CallbackKind = "retention" // Retention.Since
	CallbackExpire    CallbackKind = "expire"    // OnExpire and OnWarn
	CallbackOwner     CallbackKind = "owner"     // a cascade's Owner or OwnerKey
	CallbackPrefix    CallbackKind = "prefix"    // a cascade's prefix function
	CallbackTag       CallbackKind = "tag"       // changefeed's tag function
	CallbackParents   CallbackKind = "parents"   // changefeed's parents function
	CallbackCheck     CallbackKind = "check"     // a Schema.DefineCheck function
	CallbackConvert   CallbackKind = "convert"   // a Convert function
	CallbackOpen      CallbackKind = "open"      // a Live.OnOpen hook
	CallbackCreate    CallbackKind = "create"    // Create's init function
)

// CallbackError reports a declared function that returned an error or
// panicked. It matches ErrCallback and unwraps to Err. It is a plain
// struct, so a package outside may build one with its fields.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type CallbackError struct {
	Kind CallbackKind
	Name string // the declaration's qualified name
	Key  string // fingerprint of the row's key; empty for a check
	Err  error  // the function's error, or a *PanicError; never formatted by the library
}

// Error names the kind, the declaration and the key's fingerprint. It
// never formats Err: neither a returned error's text, which may quote
// stored data, nor a *PanicError. A panic's site is read through errors.As
// to *PanicError, or from the library's recovery log line, which carries
// its Trace.
func (e *CallbackError) Error() string {
	return ErrCallback.Error() + ": " + string(e.Kind) + " " + e.Name + location("", e.Key)
}

// Is reports whether target is ErrCallback.
func (*CallbackError) Is(target error) bool { return target == ErrCallback }

// Unwrap returns Err.
func (e *CallbackError) Unwrap() error { return e.Err }

// PanicError holds a value recovered from a panic in a function the library
// called. The library never formats Value into an error message or a log
// line: it may hold data the function read. It is for the app, through
// errors.As and OnCallbackPanic.
type PanicError struct {
	Value any
	// Trace is the recovering goroutine's frames, one "function file:line"
	// line each, the function package-qualified and the file its base name,
	// with no argument values and no frame of package runtime. Its first
	// line is the function that panicked, faulted or called runtime.Goexit,
	// or a deferred function that recovered and re-panicked.
	Trace string
}

// Error returns "panic at " followed by Trace's first line. It never
// formats Value.
func (e *PanicError) Error() string {
	site, _, _ := strings.Cut(e.Trace, "\n")
	return "panic at " + site
}

// recoveredPanic is the *PanicError of v, recovered by the deferred
// function that calls it. Trace starts past recoveredPanic and the
// deferred function, and slogx.Frames drops every frame of package
// runtime, so its first line is the function that panicked.
func recoveredPanic(v any) *PanicError {
	return &PanicError{Value: v, Trace: slogx.Frames(3)}
}

// catch runs f and answers the panic that ended it, or nil when f
// returned. It tells the two apart by f's return, not by recover, which
// answers nil for panic(nil) under GODEBUG=panicnil=1. A runtime.Goexit in
// f still ends the goroutine, so a caller handles one in its own defer.
func catch(f func()) (pe *PanicError) {
	returned := false
	defer func() {
		if !returned {
			pe = recoveredPanic(recover())
		}
	}()
	f()
	returned = true
	return nil
}

// Goexit is the Value of the *PanicError the library answers when a
// function it called ended its goroutine through runtime.Goexit, which
// recover cannot see. Compare with pe.Value == bolttable.Goexit{}.
type Goexit struct{}

// ConflictError names the unique index a write collided on. It matches
// ErrConflict. The holder row is stored and still produces the key; an
// entry whose row is absent or no longer produces it answers a
// *CorruptError instead. The refused write left no trace and the
// transaction stays usable.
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
	var parts []string
	if name != "" {
		parts = append(parts, name)
	}
	if key != "" {
		parts = append(parts, "key "+key)
	}
	return parenthesized(parts)
}

// parenthesized formats " (a, b)" for a message, or "" for no parts.
func parenthesized(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}
