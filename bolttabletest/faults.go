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

// Faults fail chosen commits and reads, for tests of an app's fault
// handling. WithFaults sets them on Options before Open or Create. A
// group-wide failure before the meta write, which fails every member of a
// Batch group with ErrCommit and reruns none, is not among them: only an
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
	// answers an error wrapping ErrCommitUnknown, its revisions are
	// delivered as one gap change, and the open is fenced.
	AfterMeta func(c Commit) bool

	// BeforeMeta observes each physical commit attempt, library
	// transactions included, after its runs' finish steps and before the
	// engine's Commit.
	BeforeMeta func(c Commit)

	// Close is asked once when an open's engine has closed; a non-nil
	// error is answered as the engine's close failure, wrapped in
	// ErrCloseFailed.
	Close func() error

	// Free is asked by DiskFree in place of the filesystem's free-space
	// call, with the data file's directory. Its answer is the bytes
	// available; an error is answered as the call's own failure. nil asks
	// the filesystem.
	Free func(dir string) (int64, error)

	// Read is asked before each engine access of a read a View, Update or
	// Batch call makes, an OnOpen hook's included, with the transaction's
	// context; parallel calls may ask it concurrently, and a Batch rerun
	// asks again. A non-nil error fails that read as a page the engine
	// could not read: it answers its zero result, a scan after the visits
	// it made, and an error errors.Is matches to ErrReadFault and to the
	// hook's error. It poisons no transaction and fences no open. DB.Report,
	// Create's init, the Report OnOpen hooks get and library reads never ask.
	Read func(ctx context.Context, r Read) error
}

// Read describes one engine access of a read to Faults.Read. A Get,
// Sequence, Index.Lookup, GetBlobHeader, Rev, Since, TableGeneration,
// PendingResets, StampHead or Declarations that reaches the engine asks
// once; Index.Row asks for its entry, then for its row when the entry
// stands and names it; a Scan, Index.Scan or ScanBlobHeaders asks at each
// step it reaches, the one that finds the end included; Counter.Total
// asks once, then at each step of the row sum it runs while the
// counter's drift flag is set.
type Read struct {
	Call      string // the method, its type first: "Table.Get", "Index.Row", "Counter.Total", "ReadTx.Since", "GetBlobHeader"
	Namespace string // the table's namespace as declared; "" for ReadTx.Rev, Since, PendingResets, StampHead and Declarations
	Table     string // the table as declared; "" where Namespace is
	Index     string // the index or counter as declared; "" for any other read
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
	sf := seam.Faults{Commit: f.Commit, Close: f.Close, Free: f.Free, Read: readFault(f.Read)}
	if f.AfterMeta != nil {
		sf.AfterMeta = func(c seam.Commit) bool { return f.AfterMeta(Commit(c)) }
	}
	if f.BeforeMeta != nil {
		sf.BeforeMeta = func(c seam.Commit) { f.BeforeMeta(Commit(c)) }
	}
	seam.SetFaults(&o, sf)
	return o
}

// WithReadFault returns o with read set, asked as Faults.Read is by the
// View calls of the open OpenReadOnly makes with o; a nil read clears it.
func WithReadFault(o bolttable.ReadOptions, read func(ctx context.Context, r Read) error) bolttable.ReadOptions {
	seam.SetReadFault(&o, readFault(read))
	return o
}

func readFault(read func(ctx context.Context, r Read) error) func(ctx context.Context, r seam.Read) error {
	if read == nil {
		return nil
	}
	return func(ctx context.Context, r seam.Read) error { return read(ctx, Read(r)) }
}
