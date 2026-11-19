// Package changefeed announces the commits of bolttable stores to web
// clients. Each commit names its kinds in one changed frame per view of the
// readers allowed to hear them, and a reader catches up on what those kinds
// changed through one read of the store's change log.
//
// A source is one bolttable DB, with its own epoch and revisions, or one
// in-memory set of parts. A logged source's kinds claim its tables, marks and
// synthetic subjects: a Rows kind answers its changed rows in a catch-up, a
// Roots kind its changed synthetic subjects as rows, and a Signal kind only
// names itself, so the reader re-reads its own row. The callbacks the feed
// hands to bolttable keep the rules of bolttable.Options.OnCommit.
package changefeed
