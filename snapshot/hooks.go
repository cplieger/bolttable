package snapshot

import (
	"context"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/sealed/v2"
)

// RestoreHook is a part's restore hook. It runs in the staged file's first
// write transaction, under the whole Op the engine bound first from the
// part's OfflinePart.Op, before the install marker, whether or not the
// current file opens; its error rolls the transaction back and refuses with
// nothing installed. Every secret of the stage is already sealed under
// Sealer, or kept marked unreadable, by the part's restore rewrites. It
// writes what the part's restore needs and reports each secret that does
// not open under Sealer. storecmd implements none of a part's rules.
type RestoreHook func(ctx context.Context, in RestoreInput) (RestoreReport, error)

// RestoreInput is what a restore hook runs on.
type RestoreInput struct {
	Tx *bolttable.Tx // the staged file's first write transaction, its Op bound
	// Current is the part's live file, opened read-only while the command
	// holds its lease; nil when there is none, it does not open, or the
	// run is ExportTo's archive check or RestoreFresh.
	Current *bolttable.ReadDB
	// Archive is the export's manifest facts; nil for a reset and a
	// restore from copies.
	Archive *ArchiveInfo
	// Sealer is the live key file's Sealer, under which every installed
	// value ends sealed.
	Sealer *sealed.Sealer
	Op     Op // OpRestore, OpReset or OpCheckArchive
	Part   Part
}

// RestoreReport is what a restore hook found.
type RestoreReport struct {
	// Unreadable names each secret of the stage that does not open under
	// Sealer, by field path validated against the part's schema. Each is
	// installed marked unreadable and reported in PartOutcome.Unreadable;
	// none refuses the install.
	Unreadable []string
}

// TrustResetHook resets the trust a part holds when the other part,
// installed, is installed in the same install. It runs in the part's
// staged file's first write transaction, under the whole Op the engine
// bound first from the part's OfflinePart.Op, after its RestoreHook when
// the part is chosen too; a part not chosen is staged from its current file
// for it. Its error refuses the install with nothing installed.
type TrustResetHook func(ctx context.Context, tx *bolttable.Tx, installed Part) error
