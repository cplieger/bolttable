package bolttable

import (
	"errors"
	"fmt"
	"path"
	"runtime"
	"slices"
	"strings"
)

// ErrClosed reports a call on a closed DB or ReadDB. Every such call
// answers a *ClosedError, which matches ErrClosed and nothing else. A writer that runs on its own schedule reads it
// as a skipped write, never as a storage fault.
var ErrClosed = errors.New("bolttable: closed")

// ErrTxDone reports a Tx or ReadTx used after the function it was
// passed to returned, or passed to a call of another open.
var ErrTxDone = errors.New("bolttable: transaction has ended")

// ErrReentrant reports a call refused inside the transaction or callback it
// runs in: it would wait for it, or begin a second transaction of the same
// handle (View, Update or Batch with a context that carries a transaction of
// the same handle), or begin a transaction on another file
// that could deadlock with it (inside a read of a writable handle, or a write
// out of path order). Each refusal wraps it with text naming the case ("View
// inside a transaction of the same handle; use tx.Read()", "transaction on
// another file inside a read", "write on another file out of path order").
var ErrReentrant = errors.New("bolttable: call refused inside the transaction or callback it runs in")

// ErrCommit wraps a commit the engine failed before its meta write, so
// nothing of it is visible: the next commit may succeed, unless a fault or
// a panic ended the engine's Commit, which fences the open's writes. It also
// wraps a writable open's failure to make its meta pages durable, any
// failure of a new file's first commit, and a panicking rollback of a write-free
// transaction or of a Batch attempt after a failed member. A page's memory fault also
// matches ErrReadFault. A failed remap answers ErrCommitUnknown, never this.
var ErrCommit = errors.New("bolttable: commit failed")

// ErrCommitUnknown reports a commit that failed at or after its meta
// write, or whose outcome the meta check cannot read (a failed remap
// among them), so it may be visible and may be durable. Its AfterCommit
// functions never run, the open is fenced, and the library never
// replays the write. It never matches ErrCommit.
var ErrCommitUnknown = errors.New("bolttable: commit outcome unknown")

// ErrWriteFenced reports an open that refuses writes until it is opened again,
// after a commit whose outcome is unknown, a commit the engine did not
// finish, or a rollback that panicked (WriteFenceError.Cause holds which).
// ErrWriteFenced and a *WriteFenceError never match ErrClosed, ErrCommit or
// ErrCommitUnknown.
var ErrWriteFenced = errors.New("bolttable: writes fenced after a storage failure")

// ErrFormat reports a file that is not a /v2 bolttable file: no library
// bucket, an earlier or foreign layout, or another schema's name.
var ErrFormat = errors.New("bolttable: file has another layout or schema")

// ErrNewerBuild reports a file a newer build wrote: a table in a form above
// this build's, or a file layout above it (*LayoutError).
var ErrNewerBuild = errors.New("bolttable: a newer build wrote the file")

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
// index, a nil AfterCommit function, an invalid declaration, or invalid
// Options. The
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

// ErrUpgrade reports an update at open that failed for a storage reason:
// too little space, an I/O error or a rename. The file is as it was, or whole
// in its new form when only the sync after the rename failed.
var ErrUpgrade = errors.New("bolttable: upgrade failed")

// ErrUpgradeBlocked reports a file this build cannot bring into its form: a
// step is missing or failed, a record is damaged, or a new unique index meets
// repeated keys. The text says which. The file is untouched, and a retry
// fails the same way until the build or the file changes.
var ErrUpgradeBlocked = errors.New("bolttable: the file cannot be updated")

// ErrUpgradePending answers a read-only open of a file this build has to
// update first, which a writable open does.
var ErrUpgradePending = errors.New("bolttable: the file is to be updated first")

// ErrSequenceExhausted reports a table whose sequence is at its
// maximum, so NextID has no number left.
var ErrSequenceExhausted = errors.New("bolttable: sequence exhausted")

// ErrNoSpace reports that the filesystem holding the store lacks the
// bytes an operation needs.
var ErrNoSpace = errors.New("bolttable: not enough free space")

// CorruptError reports stored bytes that do not decode, or a derived
// structure that contradicts its rows. It matches ErrCorrupt. Its text and
// every field but RowKey carry no stored bytes: a location is the name of
// the build's declaration there, or "[*]" where the build declares none.
// RowKey is never formatted. It does not wrap the codec's error.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type CorruptError struct {
	Namespace string      // namespace name; "bolttable" for the library's own records
	Table     string      // table name; empty for a namespace or library record
	Index     string      // the index, counter or grouped counter; empty for a row
	Key       string      // fingerprint of the stored key; empty when no key or no file applies
	RowKey    []byte      // the stored key for CorruptRowValue, which Table.ParseKey reads; never formatted
	What      CorruptWhat // which fault was found; never data
}

// Error names the fault, the structure and the key's fingerprint.
func (e *CorruptError) Error() string {
	return ErrCorrupt.Error() + ": " + string(e.What) + location(qualified(e.Namespace, e.Table, e.Index), e.Key)
}

// Is reports whether target is ErrCorrupt.
func (*CorruptError) Is(target error) bool { return target == ErrCorrupt }

// unnamed stands for a stored identity in a diagnostic (error text, an
// exported error or Finding field, a log line) where the build declares
// nothing it matches at that place.
const unnamed = "[*]"

// descriptionFault is the CorruptManifest error of the table stored under
// id, "" for the whole list of descriptions, named as s declares it.
func (s *Schema) descriptionFault(id string) *CorruptError {
	ce := &CorruptError{Namespace: libraryName, What: CorruptManifest}
	if id != "" {
		ce.Table = unnamed
		if i := slices.IndexFunc(s.tables, func(d *tableDef) bool { return d.id == id }); i >= 0 {
			ce.Namespace, ce.Table = s.tables[i].ns.name, s.tables[i].name
		}
	}
	return ce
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
	CorruptManifest      CorruptWhat = "table description is missing or does not decode"
	CorruptDerived       CorruptWhat = "derived structure disagrees with its rows"
	CorruptPage          CorruptWhat = "page check failed"
)

// CallbackKind names the kind of declared function a *CallbackError
// reports. Every package of the module reports its declared functions'
// failures through *CallbackError with one of these kinds.
type CallbackKind string

// The kinds of declared function.
const (
	CallbackIndex    CallbackKind = "index"    // an index's entries
	CallbackCounter  CallbackKind = "counter"  // a counter's weight
	CallbackEnded    CallbackKind = "ended"    // EndOptions.Ended
	CallbackRestored CallbackKind = "restored" // Options.Restored
	CallbackPrefix   CallbackKind = "prefix"   // a cascade's prefix function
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
// deferred function and leaves out every frame of package runtime, so its
// first line is the function that panicked.
func recoveredPanic(v any) *PanicError {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs)])
	var lines []string
	for more := true; more; {
		var f runtime.Frame
		if f, more = frames.Next(); f.Function != "" && !strings.HasPrefix(f.Function, "runtime.") {
			lines = append(lines, fmt.Sprintf("%s %s:%d", f.Function, path.Base(f.File), f.Line))
		}
	}
	return &PanicError{Value: v, Trace: strings.Join(lines, "\n")}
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

// undecodable is the CorruptRowValue error of the row at key; fp is the
// key's fingerprint.
func (d *tableDef) undecodable(key []byte, fp string) *CorruptError {
	return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp, RowKey: slices.Clone(key), What: CorruptRowValue}
}
