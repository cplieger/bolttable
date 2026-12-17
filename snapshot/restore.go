package snapshot

import "time"

// Op names an operation.
type Op string

// The operations an Outcome names.
const (
	OpRestore      Op = "restore"
	OpReset        Op = "reset"
	OpCheckArchive Op = "check-archive"
)

// Outcome is what an install did, or, for an archive check, would do. In
// the Outcome Finished answers, only Op, ID, Started, each part's Part and
// Abandoned are set, read from the install marker.
type Outcome struct {
	Started time.Time
	// Archive is what the archive's manifest says of itself, read once its
	// SHA-256 matched; nil for a restore from copies and a reset.
	Archive *ArchiveInfo
	Op      Op
	// ID is the operation's ID, 32 lowercase hex digits: in the install
	// marker, in the name of every copy the install took
	// (old-<n>-<generation>) and in every log record.
	ID string
	// Parts holds every part the install replaced, in part order: each
	// chosen part, and each part not chosen that was staged from its
	// current file for its trust reset.
	Parts []PartOutcome
	// CopiesSkipped names by base name, newest first, each copy newer than
	// the one a restore from copies took for a part, passed over because
	// its declarations or its layout are another build's.
	CopiesSkipped []string
	// Abandoned is set only in the Outcome Finished answers, for an
	// interrupted install that had not committed: OpenOffline abandoned it
	// with nothing installed.
	Abandoned bool
}

// PartOutcome is what an install did to one part.
type PartOutcome struct {
	Part Part
	// CopyUsed names by base name the copy a restore from copies took for
	// the part; "" otherwise.
	CopyUsed string
	// Copy names by base name the copy the install took of the part's
	// replaced live file (old-<n>-<generation>); "" when the path held no
	// file, or one that did not open (damaged, or at a layout this build
	// does not read), which CopyMissing reports.
	Copy string
	// Unreadable names by path, sorted, each secret the part's hooks
	// reported installed as unreadable; storecmd prints them, and they
	// refuse nothing.
	Unreadable []string
	// Orphans counts the cascade children Verify found without a parent
	// in the staged file.
	Orphans int
	// Chosen is false for a part staged from its current file for its
	// trust reset alone.
	Chosen      bool
	CopyMissing bool
	// TrustReset reports that the part's TrustResetHook ran on its staged
	// file.
	TrustReset bool
	// FirstStart reports a product reset that left no product file, its
	// accounts store holding no user, so the next start is a first start.
	FirstStart bool
}
