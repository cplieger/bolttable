package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

// The event table holds this row on every platform, so its row is in a
// file every platform's tests compile: TestLogEventsAreTheTable runs there.
func init() {
	eventRows["bolttable.callback.panicked"] = bolttable.LogEventRow{Level: slog.LevelError, Fields: []string{"code", "rev", "label", "trace"}}
}
