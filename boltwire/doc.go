// Package boltwire is bolttable's HTTP adapter for httpwire: the core's
// error owner and code specs, as one httpwire.Adapter an app lists once in
// each table that serves a bolttable row, and the Keyed records store, an
// httpwire.IdempotencyStore that keeps each Keyed row's answer in the
// app's own bolttable store.
package boltwire
