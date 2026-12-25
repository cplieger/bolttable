package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.panic_handler.panicked"] = bolttable.LogEventRow{Level: slog.LevelError, Fields: []string{"code", "rev", "label", "trace"}}
}
