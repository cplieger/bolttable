package bolttabletest

import (
	"testing"

	"github.com/cplieger/bolttable/v2/internal/seam"
)

// TestUpgradeStepKindsAreTheSeams pins each kind to the step value the
// core asks Faults.Upgrade with.
func TestUpgradeStepKindsAreTheSeams(t *testing.T) {
	for kind, step := range map[UpgradeStepKind]uint8{
		StepRetireAttempt: seam.StepRetireAttempt, StepChunk: seam.StepChunk, StepCopy: seam.StepCopy,
		StepCommit: seam.StepCommit, StepRetiredChunk: seam.StepRetiredChunk,
	} {
		if uint8(kind) != step {
			t.Errorf("kind %d is the core's step %d", kind, step)
		}
	}
	if seam.ErrCrash != ErrCrash {
		t.Error("the core's ErrCrash is not the kit's")
	}
}
