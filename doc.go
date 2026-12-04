// Package bolttable stores typed tables in one bbolt file.
//
// # Errors
//
// Every error the package returns is the caller's own error, returned as
// is from a function the caller passed; a context error; or an error that
// matches one of the package's sentinels through errors.Is. A typed error,
// such as *CorruptError, names the table, index and key fingerprint it is
// about and matches its sentinel. No error chain holds an error of the
// bbolt engine, and no message holds stored keys or values, or the text of
// a declared function's error or panic value.
//
// OutageClass names the outage an error means, for a health check or an
// outage page that shows no error text.
package bolttable
