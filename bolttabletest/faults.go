package bolttabletest

import (
	// The core assigns the seam's setters when it is initialised.
	_ "github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
)

// SkipPublicationSyncs makes every directory sync bolttable issues for a
// publication in this process a no-op until restore is called: a new
// name's link, a replaced name's rename and the private directory's
// creation then reach no directory sync, so a power loss can take the name
// back. It is the crash suite's red control and never belongs in a program
// that serves a store.
func SkipPublicationSyncs() (restore func()) {
	seam.SetPublishFault(true)
	return func() { seam.SetPublishFault(false) }
}
