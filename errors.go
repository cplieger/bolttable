package bolttable

import (
	"errors"
	"fmt"
	"path"
	"runtime"
	"slices"
	"strings"
)

// What the package answers. Every error matches one of these with errors.Is,
// is a context's error, or is the caller's own error returned as it is. No
// error text holds a stored key or value; a key is named by a fingerprint.
var (
	// ErrMisuse is a mistake of the calling program. The text names the rule:
	// a declaration that breaks one, a nil value, a transaction used after its
	// function returned, a View inside a transaction of the same store.
	ErrMisuse = errors.New("bolttable: invalid call")
	// ErrClosed is a call on a DB that is closed, or closing.
	ErrClosed = errors.New("bolttable: closed")

	// ErrExists is Insert's answer for a key that has a row, ErrNotFound
	// UpdateExisting's for one that has none.
	ErrExists   = errors.New("bolttable: row exists")
	ErrNotFound = errors.New("bolttable: row not found")
	// ErrConflict matches a *ConflictError, which names the unique index. The
	// refused write left nothing behind, and the transaction may go on.
	ErrConflict = errors.New("bolttable: unique index conflict")
	// ErrTooLarge is a key over 32,768 bytes or a value over the table's limit.
	ErrTooLarge = errors.New("bolttable: key or value too large")

	// ErrCommit is a save that failed whole, on a full disk for example:
	// nothing of it is stored, and the next one may succeed.
	ErrCommit = errors.New("bolttable: commit failed")
	// ErrCommitUnknown is a save that may be stored or not, because the disk
	// failed at its last step. Nothing more is written until the store is
	// opened again: end the program and let it start anew, then look.
	ErrCommitUnknown = errors.New("bolttable: commit outcome unknown")
	// ErrWriteFenced is every save after such a one. Reads go on.
	ErrWriteFenced = errors.New("bolttable: writes stopped after a storage failure")

	// ErrLocked is a store another program, or another open, has.
	ErrLocked = errors.New("bolttable: store is locked by another holder")
	// ErrNoSpace matches a *SpaceError, which says where and how much.
	ErrNoSpace = errors.New("bolttable: not enough free space")
	// ErrInvalidFile is a file that is no store at all, or whose pages are
	// damaged; ErrFormat one of another kind of store, or of version 1.
	ErrInvalidFile = errors.New("bolttable: not a valid store file")
	ErrFormat      = errors.New("bolttable: file has another layout or schema")
	// ErrCorrupt matches a *CorruptError, which names the table: a record or an
	// index of a store that is otherwise whole is damaged.
	ErrCorrupt = errors.New("bolttable: stored data is corrupt")

	// ErrWrongKey is a store whose sealed fields belong to another key file
	// (Options.Key).
	ErrWrongKey = errors.New("bolttable: the store belongs to another key")

	// ErrNewerBuild is a file a newer version of the program wrote.
	ErrNewerBuild = errors.New("bolttable: a newer build wrote the file")
	// ErrUpgradeBlocked is a file this program cannot bring into its form: a
	// step is missing or failed, a record is damaged, or a new unique index
	// meets repeated keys. The file is untouched, and trying again answers the
	// same.
	ErrUpgradeBlocked = errors.New("bolttable: the file cannot be updated")
	// ErrUpgrade is an update that the disk failed. The old file is as it was,
	// unless only the sync after the swap failed: then the new one stands.
	ErrUpgrade = errors.New("bolttable: upgrade failed")
)

// Causes that match no exported error of their own, or ErrMisuse.
var (
	errTxDone    = fmt.Errorf("%w: transaction has ended", ErrMisuse)
	errReentrant = fmt.Errorf("%w: call refused inside the transaction or callback it runs in", ErrMisuse)
	errEmptyKey  = fmt.Errorf("%w: empty key", ErrMisuse)

	errCallback          = errors.New("bolttable: declared function failed") // a *CallbackError
	errCounterRange      = errors.New("bolttable: counter total out of range")
	errSequenceExhausted = errors.New("bolttable: sequence exhausted")
	errCloseFailed       = errors.New("bolttable: close did not complete")
	errInternal          = errors.New("bolttable: internal error") // the engine answered what this library rules out
	errReadFault         = errors.New("bolttable: a page of the store file could not be read")
	errFileRefused       = errors.New("bolttable: store file refused") // a *FileError
)

// CorruptError reports a damaged record, or an index or counter that contradicts
// the records. It matches ErrCorrupt. Its text and
// every field but RowKey carry no stored bytes: a location is the name of
// the build's declaration there, or "[*]" where the build declares none.
// RowKey is never formatted. It does not wrap the codec's error.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type CorruptError struct {
	Namespace string // namespace name; "bolttable" for the library's own records
	Table     string // table name; empty for a namespace or library record
	Index     string // the index, counter or grouped counter; empty for a row
	Key       string // fingerprint of the stored key; empty when no key or no file applies
	RowKey    []byte // the damaged record's stored key, which Table.ParseKey reads; never formatted
	What      string // which fault was found; never data
}

// Error names the fault, the structure and the key's fingerprint.
func (e *CorruptError) Error() string {
	return ErrCorrupt.Error() + ": " + e.What + location(qualified(e.Namespace, e.Table, e.Index), e.Key)
}

// Is reports whether target is ErrCorrupt.
func (*CorruptError) Is(target error) bool { return target == ErrCorrupt }

// unnamed stands for a stored identity in a diagnostic (error text, an
// exported error or Finding field, a log line) where the build declares
// nothing it matches at that place.
const unnamed = "[*]"

// descriptionFault is the corruptManifest error of the table stored under
// id, "" for the whole list of descriptions, named as s declares it.
func (s *Schema) descriptionFault(id string) *CorruptError {
	ce := &CorruptError{Namespace: libraryName, What: corruptManifest}
	if id != "" {
		ce.Table = unnamed
		if i := slices.IndexFunc(s.tables, func(d *tableDef) bool { return d.id == id }); i >= 0 {
			ce.Namespace, ce.Table = s.tables[i].ns.name, s.tables[i].name
		}
	}
	return ce
}

// The faults a *CorruptError names.
const (
	corruptRowValue      = "a record is damaged, or this program cannot read it"
	corruptRowKey        = "row key does not parse"
	corruptOrder         = "keys are out of order"
	corruptIndexEntry    = "index entry does not split"
	corruptIndexRowKey   = "index entry names a row key that does not parse"
	corruptIndexDangling = "index entry names a row that is not stored"
	corruptIndexStale    = "index entry names a row that does not produce it (if its function changed, change its Revision)"
	corruptTotal         = "counter total does not decode"
	corruptRecord        = "library record does not decode"
	corruptMissing       = "recorded structure is missing"
	corruptManifest      = "table description is missing or does not decode"
	corruptDerived       = "derived structure disagrees with its rows"
	corruptPage          = "page check failed"
)

// The kinds of declared function.
const (
	callbackIndex    = "index"    // an index's entries
	callbackCounter  = "counter"  // a counter's weight
	callbackEnded    = "ended"    // EndOptions.Ended
	callbackRewrite  = "rewrite"  // Rewrite's function
	callbackRestored = "restored" // Options.Restored
	callbackCopied   = "copied"   // Options.Copied
	callbackPrefix   = "prefix"   // a cascade's prefix function
)

// CallbackError reports a declared function that returned an error or
// panicked. It unwraps to Err.
//
//nolint:govet // fieldalignment: the field order is the documented API's.
type CallbackError struct {
	Kind string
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
	return errCallback.Error() + ": " + e.Kind + " " + e.Name + location("", e.Key)
}

// Is reports whether target is errCallback.
func (*CallbackError) Is(target error) bool { return target == errCallback }

// Unwrap returns Err.
func (e *CallbackError) Unwrap() error { return e.Err }

// PanicError holds a value recovered from a panic in a function the library
// called. The library never formats Value into an error message or a log
// line: it may hold data the function read. It is for the app, through
// errors.As.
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

// goexit is the Value of the *PanicError the library answers when a
// function it called ended its goroutine through runtime.Goexit, which
// recover cannot see.
type goexit struct{}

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

// undecodable is the corruptRowValue error of the row at key; fp is the
// key's fingerprint.
func (d *tableDef) undecodable(key []byte, fp string) *CorruptError {
	return &CorruptError{Namespace: d.ns.name, Table: d.name, Key: fp, RowKey: slices.Clone(key), What: corruptRowValue}
}
