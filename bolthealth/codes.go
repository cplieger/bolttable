// Package bolthealth holds every condition code a bolttable package owns,
// as typed constants, and Codes, their one health.Codes list. It derives no
// condition: the store packages report plain facts, and the app's conditions
// function reads them and builds each health.Condition.
package bolthealth

import (
	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/health/v2"
)

// ConditionCode is one of the store's condition codes: a code label of
// the app's one <prefix>_condition{code, id} gauge family, which the app
// seeds at 0 for each code of its list (health's Series). Each constant's
// doc names the facts that raise and clear its code. Each export_ code
// names the export-folder setting, never its path.
type ConditionCode string

const (
	// CodeStoreFull is raised while ceiling's State().Full is true, its
	// since State.FullSince: the code ceiling's ErrFull answers.
	CodeStoreFull ConditionCode = "store_full"
	// CodeStoreSpaceLow is raised when, in snapshot's Status, a read input
	// is below its need: a part's DiskFree below its Space.InUseBytes
	// rounded up to the engine's next growth step, or Folder.Free below
	// three times the parts' Space.FileBytes plus 1 MiB (ExportTo's step 3).
	// An input with a -1 operand or a nil Folder is unread and raises
	// nothing. A Status with an input read and none below its need clears
	// it; one with no input read leaves it as it was.
	CodeStoreSpaceLow ConditionCode = "store_space_low"
	// CodeStoreDrift is one code over both parts, read from each part's
	// newest finished scan, as go/jobs' verify ends report it; a part with
	// no entry, its scan failed or cut short, keeps its last. Raised while
	// any part's newest finished scan has Findings above 0; cleared once
	// every part's newest finished scan is Complete with no finding.
	CodeStoreDrift ConditionCode = "store_drift"
	// CodeExportFailed is raised while Status.LastExport is a failed end, or
	// a timer start's skipped end, or Status.ExportStale is true, the last
	// two while the schedule records a producer, until an ok or partial end
	// publishes an export.
	CodeExportFailed ConditionCode = "export_failed"
	// CodeExportFolderUnavailable is raised while Status.LastExport's Class
	// is export_dir_missing or export_dir_unmarked (the configured folder is
	// missing, or its marker is missing, unreadable or holds another
	// identifier; CheckExportDir) and Status.Folder is nil.
	CodeExportFolderUnavailable ConditionCode = "export_folder_unavailable"
	// CodeExportFolderExposed is raised while Status.Folder.Warnings is not
	// empty, the custody warning (FolderReport), one instance per warning it
	// names.
	CodeExportFolderExposed ConditionCode = "export_folder_exposed"
	// CodeStoreUnavailable is one instance per store, raised while its open
	// or start has failed or its PartStatus.Serving is false (a fault closed
	// it or fenced its writes), and cleared once it serves; a store that
	// will not open raises it, never a failed conditions read. Its class
	// fact is PartStatus.Class, or bolttable.OutageClass of the open's
	// error, absent when the error has none (ErrLocked, an OnOpen hook error
	// or a context error), so it covers more failures than boltwire's
	// ErrClosed answer.
	CodeStoreUnavailable ConditionCode = "store_unavailable"
)

// Codes answers the ConditionCode constants in their order, each with its
// level, urgency, subject and facts, in a new list each call: changing an
// answer's slices leaves the next call's unchanged. The app concatenates it
// into its own list (slices.Concat(appCodes, bolthealth.Codes())), the one
// list behind its condition family, codes row and derive tests' Check.
func Codes() health.Codes {
	number, text, instant := health.FactNumber, health.FactText, health.FactInstant
	const (
		freeBytes = "Bytes free to the process in the part's filesystem."
		needBytes = "Bytes the part's next compaction needs."
		findings  = "Findings of the part's newest finished verify."
		class     = "class"
	)
	return health.Codes{
		{
			Name: string(CodeStoreFull), Level: health.LevelProblem, Urgent: true,
			Facts: []health.FactSpec{
				{Name: "in_use_bytes", Kind: number, Reading: true, Meaning: "Bytes the store holds."},
				{Name: "max_bytes", Kind: number, Meaning: "The size the store may not pass."},
			},
			Meaning: "The store has reached its size ceiling and refuses writes that add data.",
		},
		{
			Name: string(CodeStoreSpaceLow), Level: health.LevelWarning,
			Facts: []health.FactSpec{
				{Name: "accounts_free_bytes", Kind: number, Reading: true, Optional: true, Meaning: freeBytes},
				{Name: "product_free_bytes", Kind: number, Reading: true, Optional: true, Meaning: freeBytes},
				{Name: "accounts_need_bytes", Kind: number, Optional: true, Meaning: needBytes},
				{Name: "product_need_bytes", Kind: number, Optional: true, Meaning: needBytes},
				{Name: "export_free_bytes", Kind: number, Reading: true, Optional: true, Meaning: "Bytes free in the export folder's filesystem."},
				{Name: "export_need_bytes", Kind: number, Optional: true, Meaning: "Bytes the next export needs."},
			},
			Meaning: "A store file's disk or the export folder has less free space than the next compaction or export needs.",
		},
		{
			Name: string(CodeStoreDrift), Level: health.LevelProblem,
			Facts: []health.FactSpec{
				{Name: "accounts_findings_count", Kind: number, Reading: true, Optional: true, Meaning: findings},
				{Name: "product_findings_count", Kind: number, Reading: true, Optional: true, Meaning: findings},
			},
			Meaning: "A verify found stored data that disagrees with what the store records about it.",
		},
		{
			Name: string(CodeExportFailed), Level: health.LevelWarning,
			Facts: []health.FactSpec{
				{Name: "result", Kind: text, Values: []string{"failed", "skipped"}, Optional: true, Meaning: "How the newest export run ended."},
				{Name: class, Kind: text, Optional: true, Meaning: "Why the newest export run failed or was skipped."},
				{Name: "ended_at", Kind: instant, Optional: true, Meaning: "When the newest export run ended."},
				{Name: "last_export_at", Kind: instant, Optional: true, Meaning: "When the newest published export was taken."},
			},
			Meaning: "The newest scheduled export failed or could not run, or the newest published export is over 48 hours old.",
		},
		{
			Name: string(CodeExportFolderUnavailable), Level: health.LevelWarning,
			Facts: []health.FactSpec{
				{Name: class, Kind: text, Values: []string{"export_dir_missing", "export_dir_unmarked"}, Meaning: "Why the folder cannot be used."},
			},
			Meaning: "The configured export folder is missing, or its marker does not match this installation.",
		},
		{
			Name: string(CodeExportFolderExposed), Subject: "check", Level: health.LevelWarning,
			Facts: []health.FactSpec{
				{Name: "mode", Kind: text, Optional: true, Meaning: "The permission bits in octal."},
			},
			Meaning: "An export in the export folder may be readable beyond the app's own user.",
		},
		{
			Name: string(CodeStoreUnavailable), Subject: "store", Level: health.LevelProblem, Urgent: true,
			Facts: []health.FactSpec{
				{Name: class, Kind: text, Values: bolttable.Class("").Values(), Optional: true, Meaning: "The outage class of the open's or the fault's error."},
			},
			Meaning: "A store file did not open, a fault closed it, or a fault fenced its writes, so the app cannot serve its data.",
		},
	}
}
