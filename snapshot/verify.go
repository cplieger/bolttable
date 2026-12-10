package snapshot

import (
	"context"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/sealed/v2"
)

// VerifyHook is a part's own logical checks, report-only, the counterpart
// of its RestoreHook: it runs in one read transaction of the part's file
// after the core's Verify, opens what it must with Sealer, writes nothing,
// and answers each check that found cases, by name and count, never a
// stored byte, key or secret. An error is a check that could not run.
type VerifyHook func(ctx context.Context, in VerifyInput) ([]VerifyFinding, error)

// VerifyInput is what a verify hook reads.
type VerifyInput struct {
	Tx     *bolttable.ReadTx
	Sealer *sealed.Sealer // the live key file's
}

// VerifyFinding is one check of a verify hook that found cases.
type VerifyFinding struct {
	Check string // the hook's name for it, [a-z0-9_]+
	Count int64  // its cases, at least 1
}
