package bolttable

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"
)

type noBranches struct{}

func (noBranches) Error() string   { return "no branches" }
func (noBranches) Unwrap() []error { return nil }

type wrapsNothing struct{}

func (wrapsNothing) Error() string { return "wraps nothing" }
func (wrapsNothing) Unwrap() error { return nil }

func TestEndedByOnlyTheContextsError(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer cancelExpired()
	for _, c := range []struct {
		name string
		ctx  context.Context //nolint:containedctx // each case's context
		err  error
		want bool
	}{
		{"its error", cancelled, context.Canceled, true},
		{"its error wrapped", cancelled, fmt.Errorf("filesafe: %w", context.Canceled), true},
		{"a join of its error alone", cancelled, errors.Join(fmt.Errorf("a: %w", context.Canceled), context.Canceled), true},
		{"an expired deadline's error", expired, context.DeadlineExceeded, true},
		{"a join with a storage failure", cancelled, errors.Join(context.Canceled, syscall.EIO), false},
		{"its error wrapped beside a storage failure", cancelled, fmt.Errorf("%w: %w", syscall.EIO, context.Canceled), false},
		{"a storage failure", cancelled, syscall.EIO, false},
		{"no error", cancelled, nil, false},
		{"its error while it runs", t.Context(), context.Canceled, false},
		{"another context's error", cancelled, context.DeadlineExceeded, false},
		{"a join with no branch", cancelled, noBranches{}, false},
		{"a wrapper of nothing", cancelled, wrapsNothing{}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := endedBy(c.ctx, c.err); got != c.want {
				t.Errorf("endedBy = %v, want %v", got, c.want)
			}
		})
	}
}

func TestLeaseErrorKeepsAFailureJoinedWithTheContextsEnd(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := leaseError(cancelled, "x.db.lock", fmt.Errorf("filesafe: %w", context.Canceled)); !errors.Is(err, context.Canceled) || isFileError(err) {
		t.Errorf("a wait the context ended = %v, want its error, no *FileError", err)
	}
	err := leaseError(cancelled, "x.db.lock", errors.Join(context.Canceled, syscall.EIO))
	if fe, ok := errors.AsType[*FileError](err); !ok || fe.Check != FileLock || !errors.Is(err, syscall.EIO) {
		t.Errorf("a lock-file failure joined with the context's end = %v, want a *FileError of the lock file holding EIO", err)
	}
}

func isFileError(err error) bool {
	_, ok := errors.AsType[*FileError](err)
	return ok
}
