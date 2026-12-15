# Upgrading

Each boltwire release requires the bolttable tag its tests ran on in its `go.mod` (`require github.com/cplieger/bolttable/v2 <tag>`), whose path `go list -m -json github.com/cplieger/bolttable/boltwire@<tag>` answers in its `GoMod` field; `git diff <old tag>..<new tag> -- boltwire/docs/migrating.md` shows the steps between two pins.
