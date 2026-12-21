package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

// An open logs each pending reset.
func init() {
	eventRows["bolttable.reset.pending"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"table_id", "code"}}
}
