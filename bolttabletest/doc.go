// Package bolttabletest holds test helpers for programs built on
// bolttable. The golden helpers pin what a declaration stores, so a change
// of stored bytes fails its own pull request, not a lookup in production.
//
// A golden file is encoding/json of one object, two-space indented with a
// final newline, its cases in name order and its bytes lowercase hex ("" for
// none). A file with an unknown member, trailing data, another version,
// kind or format, or bad hex fails before any case, in every mode. A case
// name is 1 to 64 bytes of ASCII letters, digits, '.', '-' and '_'.
//
// UPDATE_GOLDEN=1 rewrites a file, but never records new bytes for a case
// under the revision that wrote the old ones, nor keeps one its codec no
// longer reads: that fails, printing a fresh revision to declare. Every
// failure names the case, what changed and the regeneration command.
package bolttabletest
