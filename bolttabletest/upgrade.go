package bolttabletest

import "github.com/cplieger/bolttable/v2/internal/seam"

// UpgradeStepKind names a step of the upgrade at open at which
// Faults.Upgrade is asked.
type UpgradeStepKind uint8

// The step kinds, in the order an open's upgrade reaches them.
const (
	StepRetireAttempt = UpgradeStepKind(seam.StepRetireAttempt) // moving an earlier attempt's staging to the retired area
	StepChunk         = UpgradeStepKind(seam.StepChunk)         // one staging chunk's transaction
	StepCopy          = UpgradeStepKind(seam.StepCopy)          // the copies/old-<n> copy
	StepCommit        = UpgradeStepKind(seam.StepCommit)        // the commit point's transaction
	StepRetiredChunk  = UpgradeStepKind(seam.StepRetiredChunk)  // one transaction of the retired area's deletion
)

// UpgradeStep is one step Faults.Upgrade is asked at.
type UpgradeStep struct {
	Kind UpgradeStepKind
	// N is the ordinal of a StepChunk or StepRetiredChunk within its
	// open, from 1; 0 for the other kinds.
	N int
}

// ErrCrash stops the work at the step whose Faults.Upgrade returns it, as a
// process kill would: nothing after the step runs and no earlier committed
// step is rolled back or cleaned up. The open answers an error wrapping
// it and releases a lease it took: an Options.Lock it adopted stays the
// caller's, and a Live keeps its lease and is left with no open. The
// retired area's deletion stops until the next open.
var ErrCrash = seam.ErrCrash
