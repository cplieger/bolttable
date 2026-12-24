package bolttable

import (
	"context"
	"log/slog"
)

// logEvent is one kind of line the package writes. The names are API.
type logEvent struct {
	name  string
	level slog.Level
}

var (
	eventCallbackPanicked   = logEvent{"bolttable.callback.panicked", slog.LevelError}
	eventEngineFileReopened = logEvent{"bolttable.engine.file_reopened", slog.LevelError}
	eventFenceCauseDropped  = logEvent{"bolttable.fence.cause_dropped", slog.LevelWarn}
	eventEndedLeft          = logEvent{"bolttable.ended.left", slog.LevelError}
	eventCopiesLeft         = logEvent{"bolttable.copies.left", slog.LevelWarn}
	eventMetaDamaged        = logEvent{"bolttable.meta.damaged", slog.LevelWarn} // the newest save may be missing
	eventShrinkLeft         = logEvent{"bolttable.shrink.left", slog.LevelWarn}
	eventFileReadable       = logEvent{"bolttable.file.readable_by_all", slog.LevelWarn}
)

// log writes the event with pairs of a field and its text.
func (e logEvent) log(l *slog.Logger, fields ...any) {
	l.Log(context.Background(), e.level, e.name, fields...)
}
