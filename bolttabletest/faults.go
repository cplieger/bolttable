package bolttabletest

import (
	"context"

	"github.com/cplieger/bolttable/v2"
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

// Faults fail chosen commits, for tests of an app's write-fault handling.
// WithFaults sets them on Options before Open or Create. A group-wide
// failure before the meta write, which fails every member of a Batch
// group with ErrCommit and reruns none, is not among them: only an
// RLIMIT_FSIZE child process reproduces it.
type Faults struct {
	// Commit is asked once per run of every Update and Batch call, after
	// its fn and finish step, with the call's context; library
	// transactions never ask it. A non-nil error fails the selected run as
	// its finish step would fail: the run rolls back, no callback runs,
	// the open is not fenced, and the call answers an error wrapping
	// ErrCommit and the hook's error. Under Batch the selected member
	// leaves its group run and runs alone, where it is asked again, while
	// its siblings commit.
	Commit func(ctx context.Context) error

	// AfterMeta is asked once per physical commit that succeeded, library
	// transactions included. true makes it answer as if its sync failed
	// after the meta write: the commit is on disk, every call of it
	// answers an error wrapping ErrCommitUnknown, and the open is fenced.
	// The app revisions it reserved are delivered as one gap change; a
	// library transaction, which reserves none, fences over the changes
	// already queued for delivery.
	AfterMeta func(c Commit) bool

	// BeforeMeta observes each physical commit attempt, library
	// transactions included, after its runs' finish steps and before the
	// engine's Commit.
	BeforeMeta func(c Commit)

	// Close is asked once when an open's engine has closed; a non-nil
	// error is answered as the engine's close failure, wrapped in
	// ErrCloseFailed.
	Close func() error

	// Free is asked in place of the filesystem's free-space call by
	// DiskFree, with the data file's directory, and by the copy an
	// upgrade at open takes, with the directory it writes the copy in. Its
	// answer is the bytes available. An error fails DiskFree or the copy's
	// check; asked after a copy step ran out of space, an error leaves the
	// *SpaceError's Free at 0. nil asks the filesystem.
	Free func(dir string) (int64, error)

	// Upgrade is asked at each step of the open's stored-contract work
	// and of the retired area's deletion, inside the step's transaction
	// before it commits (before the copy starts, for StepCopy). A non-nil
	// error fails the work at that step, as the step's own failure would;
	// ErrCrash stops it there as a process kill would.
	Upgrade func(step UpgradeStep) error
}

// Commit describes one physical commit attempt to Faults.BeforeMeta and
// Faults.AfterMeta.
type Commit struct {
	Labels  []string // the operation labels of its calls, in join order
	N       uint64   // the attempt's ordinal on its open, from 1; never reused
	Library bool     // a library transaction
}

// WithFaults returns o with f set.
func WithFaults(o bolttable.Options, f Faults) bolttable.Options { //nolint:gocritic // hugeParam: Options by value is the exported signature
	sf := seam.Faults{Commit: f.Commit, Close: f.Close, Free: f.Free}
	if f.AfterMeta != nil {
		sf.AfterMeta = func(c seam.Commit) bool { return f.AfterMeta(Commit(c)) }
	}
	if f.BeforeMeta != nil {
		sf.BeforeMeta = func(c seam.Commit) { f.BeforeMeta(Commit(c)) }
	}
	if f.Upgrade != nil {
		sf.Upgrade = func(step uint8, n int) error { return f.Upgrade(UpgradeStep{Kind: UpgradeStepKind(step), N: n}) }
	}
	seam.SetFaults(&o, sf)
	return o
}
