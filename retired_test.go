package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

// The retired area's deletion logs on every system the package builds for.
func init() {
	eventRows["bolttable.retired.deleted"] = bolttable.LogEventRow{Level: slog.LevelInfo, Fields: []string{"rows"}}
	eventRows["bolttable.retired.retried"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"error_type"}}
	eventRows["bolttable.retired.stopped"] = bolttable.LogEventRow{Level: slog.LevelError, Fields: []string{"error_type"}}
}
