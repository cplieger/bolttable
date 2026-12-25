package bolttable_test

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
	bolterrors "go.etcd.io/bbolt/errors"
)

// closedCase is one arm of TestErrClosedIdentity: run makes one call on a
// closed handle and answers its error; store is the Options.Name the
// *ClosedError must carry and class its Class. A unit that adds a call or
// a closing path appends its arm from its own test file's init function.
type closedCase struct {
	run   func(t *testing.T) error
	name  string
	store string
	class bolttable.Class
}

var closedCases []closedCase

func TestErrClosedIdentity(t *testing.T) {
	for _, c := range closedCases {
		t.Run(c.name, func(t *testing.T) {
			err := c.run(t)
			if !errors.Is(err, bolttable.ErrClosed) {
				t.Fatalf("%v, want an error matching ErrClosed", err)
			}
			for _, other := range []error{bolterrors.ErrDatabaseNotOpen, bolttable.ErrCommit, bolttable.ErrCommitUnknown, bolttable.ErrWriteFenced, bolttable.ErrCallback} {
				if errors.Is(err, other) {
					t.Errorf("%v matches %v", err, other)
				}
			}
			ce, ok := errors.AsType[*bolttable.ClosedError](err)
			if !ok || ce.Store != c.store || ce.Class != c.class {
				t.Errorf("%#v, want a *ClosedError of store %q and class %q", err, c.store, c.class)
			}
		})
	}
}
