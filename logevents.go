package bolttable

import (
	"context"
	"log/slog"
)

// logEvent is one line the package writes, named by its row in
// logEvents, so every event the package can log is a row of the table
// TestLogEventsAreTheTable checks. The events are API: adding, renaming
// or changing one changes that test's table.
type logEvent int

const (
	eventCallbackPanicked logEvent = iota
	eventEngineFileReopened
	eventPanicHandlerPanicked
	eventFenceCauseDropped
	eventFileReadable
	eventEndedLeft
	eventCount
)

// logEventRow is an event's msg, level and the fields beyond part it
// carries, in order.
type logEventRow struct {
	name   string
	fields []string
	level  slog.Level
}

// fieldCode is the field that names an event's cause, a word from a
// closed set; fieldLabel carries a call's operation label.
const (
	fieldCode  = "code"
	fieldLabel = "label"
)

// logEvents is every event's row; an event with no row has an empty name,
// which the test refuses.
var logEvents = [eventCount]logEventRow{
	eventCallbackPanicked:     {name: "bolttable.callback.panicked", level: slog.LevelError, fields: []string{fieldCode, fieldLabel, "trace"}},
	eventEngineFileReopened:   {name: "bolttable.engine.file_reopened", level: slog.LevelError},
	eventPanicHandlerPanicked: {name: "bolttable.panic_handler.panicked", level: slog.LevelError, fields: []string{fieldCode, fieldLabel, "trace"}},
	eventFenceCauseDropped:    {name: "bolttable.fence.cause_dropped", level: slog.LevelWarn, fields: []string{fieldCode}},
	eventEndedLeft:            {name: "bolttable.ended.left", level: slog.LevelError, fields: []string{"error"}},
	eventFileReadable:         {name: "bolttable.file.readable_by_all", level: slog.LevelWarn, fields: []string{"file"}},
}

// log writes the event with one value per field, in the table's order.
func (e logEvent) log(l *slog.Logger, values ...string) {
	row := &logEvents[e]
	attrs := make([]slog.Attr, 0, len(row.fields))
	for i, f := range row.fields {
		v := ""
		if i < len(values) {
			v = values[i]
		}
		attrs = append(attrs, slog.String(f, v))
	}
	l.LogAttrs(context.Background(), row.level, row.name, attrs...)
}
