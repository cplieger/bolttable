package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.drift.flagged"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"table_id", "code"}}
}
