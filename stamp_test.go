package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.stamp.record_replaced"] = bolttable.LogEventRow{Level: slog.LevelWarn}
}
