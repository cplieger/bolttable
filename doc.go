// Package bolttable stores typed tables in one bbolt file.
//
// An error the package returns is the caller's own error, returned as is
// from a function passed to the call; a context error; or an error matching
// a sentinel of the package through errors.Is. Beside them stand an error
// matching errors.ErrUnsupported on a system the store does not support,
// and a *PanicError whose Value is Goexit{} for a grouped call whose
// function called runtime.Goexit. A declared function's failure is a
// *CallbackError, unwrapping to its own error or its panic's *PanicError.
// No engine error reaches a caller unless a function the caller passed
// returned it, and no message the package builds holds stored keys or
// values or the text of a declared function's error or panic value.
// OutageClass names why a file does not serve, for a recovery page, a
// store-status view or a log line, not a health check; WriteOutcome
// classes a write's answer for an app's one write helper.
package bolttable
