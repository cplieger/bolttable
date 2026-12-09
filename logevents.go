package bolttable

import (
	"context"
	"errors"
	"log/slog"
)

// logEvent is one line the package writes: its msg, level and the fields
// beyond part it carries, in order. The events are API: adding, renaming
// or changing one changes TestLogEventsAreTheTable's table.
type logEvent struct {
	name   string
	fields []string
	level  slog.Level
}

var (
	eventEntryLeft      = logEvent{name: "bolttable.entry.left", level: slog.LevelWarn, fields: []string{"code"}}
	eventWorkSyncFailed = logEvent{name: "bolttable.work.sync_failed", level: slog.LevelWarn, fields: []string{"error_type"}}
)

// logEvents is every event of the package.
var logEvents = []logEvent{eventEntryLeft, eventWorkSyncFailed}

// log writes the event with one value per field, in the table's order.
func (e logEvent) log(l *slog.Logger, values ...string) {
	attrs := make([]slog.Attr, 0, len(e.fields))
	for i, f := range e.fields {
		v := ""
		if i < len(values) {
			v = values[i]
		}
		attrs = append(attrs, slog.String(f, v))
	}
	l.LogAttrs(context.Background(), e.level, e.name, attrs...)
}

// errorType answers the Go name of the module's typed error or sentinel
// err matches, the only form an error takes in a log field.
func errorType(err error) string {
	if _, ok := errors.AsType[*FileError](err); ok {
		return "FileError"
	}
	return "other"
}
