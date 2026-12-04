// Package bolttable stores typed tables in one bbolt file.
//
// # Errors
//
// An error the package returns is the caller's own error, returned as is
// from a function passed to the call; a context error; on a system the store
// does not support, an error matching errors.ErrUnsupported; for a grouped
// call whose function called runtime.Goexit, a *PanicError whose Value is
// Goexit{}; or an error matching a sentinel of the package through errors.Is.
// A declared function's failure is a *CallbackError, which unwraps to the
// function's own error or to the *PanicError of its panic. Engine failures
// are translated, so a bbolt error reaches a caller only where a function
// the caller passed returned it. No message the package builds holds stored
// keys or values, or the text of a declared function's error or panic value.
// OutageClass names the outage an error means, for a health check.
package bolttable
