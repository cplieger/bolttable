package bolttabletest

import (
	"errors"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

// UpgradeStepKind names a step of the upgrade at open at which
// Faults.Upgrade is asked.
type UpgradeStepKind uint8

const (
	StepRetireAttempt UpgradeStepKind = iota + 1 // moving an earlier attempt's staging to the retired area
	StepChunk                                    // one staging chunk's transaction
	StepCopy                                     // the copies/old-<n> copy
	StepCommit                                   // the commit point's transaction
	StepRetiredChunk                             // one transaction of the retired area's deletion
)

// UpgradeStep is one step Faults.Upgrade is asked at.
type UpgradeStep struct {
	Kind UpgradeStepKind
	// N is the ordinal of a StepChunk or StepRetiredChunk within its
	// open, from 1; 0 for the other kinds.
	N int
}

// ErrCrash, returned by Faults.Upgrade, stops the work at that step as a
// process kill would: nothing after the step runs, no earlier committed
// step is rolled back or cleaned up, and an open's lease is released. An
// open answers an error wrapping ErrCrash; the retired area's deletion
// stops until the next open.
var ErrCrash = errors.New("bolttabletest: simulated crash")

func init() { seam.ErrCrash = ErrCrash }
