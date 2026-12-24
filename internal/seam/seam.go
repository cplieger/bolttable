// Package seam holds the hooks through which the test kit reaches the core's
// unexported test faults. The core assigns each one when it is initialised;
// nothing else assigns them.
package seam

import (
	"context"
	"time"
)

// SetPublishFault is assigned by the core: while skip is true, every
// directory sync of a publication is a no-op, the crash suite's red
// control, which must then find a lost name.
var SetPublishFault func(skip bool)

// Faults are bolttabletest.Faults as the core reads them; Commit describes
// one physical commit attempt to BeforeMeta and AfterMeta, with
// bolttabletest.Commit's fields.
type Faults struct {
	Commit     func(ctx context.Context) error
	AfterMeta  func(c Commit) bool
	BeforeMeta func(c Commit)
	Close      func() error
}

// Commit is bolttabletest.Commit.
type Commit struct {
	Labels []string
	N      uint64
}

// SetFaults is assigned by the core: it sets f on o, a *bolttable.Options.
var SetFaults func(o any, f Faults)

// Crash is assigned by the core: it stops h, a *bolttable.DB, as bolttabletest.Crash describes, waiting up to wait for
// the calls in flight; an error names what was still in flight or why h
// cannot crash.
var Crash func(h any, wait time.Duration) error
