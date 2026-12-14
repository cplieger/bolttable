package bolttable_test

import (
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// writeOutcomeCase is one arm of TestWriteOutcomeTable beyond the
// catalogue's rows. check, when set, asserts what else the answer carries.
type writeOutcomeCase struct {
	name  string
	err   func(*testing.T) error
	want  bolttable.Outcome
	check func(*testing.T, error)
}

// writeOutcomeCases is the arms beyond the catalogue's rows. A unit that
// produces an answer appends its arms from its own test file's init
// function.
var writeOutcomeCases = []writeOutcomeCase{
	{name: "nil", err: fixed(nil), want: bolttable.OutcomeCommitted},
	{name: "caller's own", err: fixed(errors.New("app")), want: refused},
	{
		name: "callback over the caller's error",
		err:  fixed(&bolttable.CallbackError{Kind: bolttable.CallbackIndex, Err: errors.New("app")}),
		want: refused,
	},
	{
		name: "callback over ErrCommit",
		err:  fixed(&bolttable.CallbackError{Kind: bolttable.CallbackOpen, Err: bolttable.ErrCommit}),
		want: writeFault,
	},
	{
		name: "memory fault in a commit",
		err:  fixed(fmt.Errorf("%w: %w", bolttable.ErrCommit, bolttable.ErrInvalidFile)),
		want: writeFault,
	},
	{
		name: "ENOSPC under ErrCommit",
		err:  fixed(fmt.Errorf("%w: %w", bolttable.ErrCommit, syscall.ENOSPC)),
		want: writeFault,
		check: func(t *testing.T, err error) {
			if !errors.Is(err, syscall.ENOSPC) {
				t.Error("errors.Is(err, ENOSPC) = false")
			}
		},
	},
	{
		name: "CorruptError",
		err:  fixed(fmt.Errorf("get: %w", &bolttable.CorruptError{Namespace: "app", Table: "users", What: bolttable.CorruptRowValue})),
		want: corruptRow,
		check: func(t *testing.T, err error) {
			ce, ok := errors.AsType[*bolttable.CorruptError](err)
			if !ok || ce.Namespace != "app" || ce.Table != "users" {
				t.Errorf("errors.As finds %+v, want namespace app and table users", ce)
			}
		},
	},
	{name: "bare ErrCorrupt", err: fixed(bolttable.ErrCorrupt), want: corruptRow, check: noCorruptError},
	{
		name:  "callback over ErrCorrupt",
		err:   fixed(&bolttable.CallbackError{Kind: bolttable.CallbackCheck, Err: fmt.Errorf("check: %w", bolttable.ErrCorrupt)}),
		want:  corruptRow,
		check: noCorruptError,
	},
	{name: "ErrInvalidFile outside a commit", err: fixed(bolttable.ErrInvalidFile), want: corruptRow, check: noCorruptError},
}

func noCorruptError(t *testing.T, err error) {
	t.Helper()
	if ce, ok := errors.AsType[*bolttable.CorruptError](err); ok {
		t.Errorf("errors.As finds %+v, want no *CorruptError", ce)
	}
}

func TestWriteOutcomeTable(t *testing.T) {
	for _, s := range sentinels {
		assertOutcome(t, s.name, s.err, s.outcome)
		assertOutcome(t, s.name+" wrapped", fmt.Errorf("op: %w", s.err), s.outcome)
	}
	for _, c := range typedErrors {
		assertOutcome(t, c.name, c.err, c.outcome)
	}
	for _, c := range writeOutcomeCases {
		t.Run(c.name, func(t *testing.T) {
			err := c.err(t)
			assertOutcome(t, c.name, err, c.want)
			if c.check != nil {
				c.check(t, err)
			}
		})
	}
}

func assertOutcome(t *testing.T, name string, err error, want bolttable.Outcome) {
	t.Helper()
	if got := bolttable.WriteOutcome(err); got != want {
		t.Errorf("%s: WriteOutcome = %d, want %d", name, got, want)
	}
}
