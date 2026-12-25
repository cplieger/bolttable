package bolttable_test

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// commitUnknownCase is one real commit-failure answer of
// TestCommitUnknownIsNotErrCommit: unknown says which sentinel it matches.
type commitUnknownCase struct {
	err     func(*testing.T) error
	name    string
	unknown bool
}

// commitUnknownCases is every arm. A unit that produces a commit-failure
// answer appends its arms from its own test file's init function.
var commitUnknownCases []commitUnknownCase

func TestCommitUnknownIsNotErrCommit(t *testing.T) {
	if errors.Is(bolttable.ErrCommitUnknown, bolttable.ErrCommit) || errors.Is(bolttable.ErrCommit, bolttable.ErrCommitUnknown) {
		t.Error("ErrCommit and ErrCommitUnknown match each other")
	}
	for _, c := range commitUnknownCases {
		t.Run(c.name, func(t *testing.T) {
			err := c.err(t)
			if errors.Is(err, bolttable.ErrCommitUnknown) != c.unknown || errors.Is(err, bolttable.ErrCommit) == c.unknown {
				t.Errorf("answer %v: ErrCommitUnknown %v, ErrCommit %v; want exactly one, unknown %v",
					err, errors.Is(err, bolttable.ErrCommitUnknown), errors.Is(err, bolttable.ErrCommit), c.unknown)
			}
		})
	}
}
