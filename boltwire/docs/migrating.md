# Upgrading

Each boltwire release requires the bolttable tag its tests ran on in its `go.mod` (`require github.com/cplieger/bolttable/v2 <tag>`), whose path `go list -m -json github.com/cplieger/bolttable/boltwire@<tag>` answers in its `GoMod` field; `git diff <old tag>..<new tag> -- boltwire/docs/migrating.md` shows the steps between two pins.

## A page the store file cannot read answers `unreadable`

This boltwire requires bolttable/v2 v2.0.0-dev.15, where a page of the store file that cannot be read answers `ErrReadFault`, class `unreadable`, in place of `ErrInvalidFile`, class `damaged`. boltwire answers it with the `unreadable` class code, a 503 that committed nothing, whose remediation says to check the server's log and retry; the answer's message is `ErrReadFault`'s text. A read fault inside a commit answers `unwritable` through `ErrCommit` where it answered `damaged`, and `outcome_unknown` through `ErrCommitUnknown` as before. `damaged` keeps the files whose bytes failed a check.

1. Where a client or an outage page acts on `damaged` to ask for a restore from a backup, handle `unreadable` and `unwritable` apart: check the server's log and the disk, then retry or restart the server, which reads the file again.
2. In the app itself, follow bolttable's docs/migrating.md from your previous bolttable pin through v2.0.0-dev.15.
