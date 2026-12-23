package bolttable_test

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

type commitUnknownCase struct {
	err     func(*testing.T) error
	name    string
	unknown bool
}

// Platform-specific fixtures register commit-failure cases in init.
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
