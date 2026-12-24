package bolttable_test

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.fence.cause_dropped"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"code"}}
	cause := fmt.Errorf("%w: sync failed", bolttable.ErrCommitUnknown)
	typedErrors = append(typedErrors, typedRow{
		name:  "WriteFenceError",
		err:   &bolttable.WriteFenceError{Cause: cause, Labels: []string{"op"}},
		match: bolttable.ErrWriteFenced, class: unwritable, outcome: writeFault,
		parts: []string{bolttable.ErrWriteFenced.Error(), "open the store again", cause.Error()},
	})
	writeOutcomeCases = append(writeOutcomeCases, writeOutcomeCase{
		name: "a lost mapping's fence joined with ErrCloseFailed",
		err: fixed(errors.Join(
			&bolttable.WriteFenceError{Cause: fmt.Errorf("%w: remap failed", bolttable.ErrCommitUnknown)},
			fmt.Errorf("%w: engine close", bolttable.ErrCloseFailed),
		)),
		want: writeFault,
		check: func(t *testing.T, err error) {
			if class, ok := bolttable.OutageClass(err); !ok || class != unwritable {
				t.Errorf("OutageClass = %v, %v; want unwritable, first in its order", class, ok)
			}
		},
	})
}
