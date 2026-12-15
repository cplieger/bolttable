package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.changelog.damaged"] = bolttable.LogEventRow{Level: slog.LevelWarn, Fields: []string{"rev"}}
}
