package bolttable_test

import (
	"log/slog"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	eventRows["bolttable.callback.panicked"] = bolttable.LogEventRow{Level: slog.LevelError, Fields: []string{"code", "label", "trace"}}
	eventRows["bolttable.panic_handler.panicked"] = bolttable.LogEventRow{Level: slog.LevelError, Fields: []string{"code", "label", "trace"}}
}
