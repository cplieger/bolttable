# Upgrading

Each boltwire release requires the bolttable tag its tests ran on in its `go.mod` (`require github.com/cplieger/bolttable/v2 <tag>`), whose path `go list -m -json github.com/cplieger/bolttable/boltwire@<tag>` answers in its `GoMod` field; `git diff <old tag>..<new tag> -- boltwire/docs/migrating.md` shows the steps between two pins.

## A page the store file cannot read answers `unreadable`

This boltwire requires bolttable/v2 v2.0.0-dev.15, where a page of the store file that cannot be read answers `ErrReadFault`, class `unreadable`, in place of `ErrInvalidFile`, class `damaged`. boltwire answers it with the `unreadable` class code, a 503 that committed nothing, whose remediation says to check the server's log and retry. A read fault inside a commit still answers `unwritable`, and `damaged` keeps the files whose bytes failed a check.

1. Where a client or an outage page acts on `damaged` to ask for a restore from a backup, handle `unreadable` apart: check the server's log and the disk, then retry or restart the server, which reads the file again.
2. Follow bolttable's docs/migrating.md for v2.0.0-dev.15 in the app itself.
