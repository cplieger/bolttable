package bolttable

import (
	"context"
	"errors"
	"log/slog"
)

// logEvent is one line the package writes, named by its row in
// logEvents, so every event the package can log is a row of the table
// TestLogEventsAreTheTable checks. The events are API: adding, renaming
// or changing one changes that test's table.
type logEvent int

const (
	eventCallbackPanicked logEvent = iota
	eventEntryLeft
	eventWorkSyncFailed
	eventEngineFileReopened
	eventDriftFlagged
	eventStampRecordReplaced
	eventPanicHandlerPanicked
	eventFenceCauseDropped
	eventPinLeaked
	eventResetPending
	eventRetiredDeleted
	eventRetiredRetried
	eventRetiredStopped
	eventChangelogDamaged
	eventFileReachable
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
	fieldCode      = "code"
	fieldLabel     = "label"
	fieldErrorType = "error_type"
	fieldRev       = "rev"
)

// logEvents is every event's row; an event with no row has an empty name,
// which the test refuses.
var logEvents = [eventCount]logEventRow{
	eventCallbackPanicked:     {name: "bolttable.callback.panicked", level: slog.LevelError, fields: []string{fieldCode, fieldRev, fieldLabel, "trace"}},
	eventEntryLeft:            {name: "bolttable.entry.left", level: slog.LevelWarn, fields: []string{fieldCode}},
	eventWorkSyncFailed:       {name: "bolttable.work.sync_failed", level: slog.LevelWarn, fields: []string{fieldErrorType}},
	eventEngineFileReopened:   {name: "bolttable.engine.file_reopened", level: slog.LevelError},
	eventDriftFlagged:         {name: "bolttable.drift.flagged", level: slog.LevelWarn, fields: []string{"table_id", fieldCode}},
	eventStampRecordReplaced:  {name: "bolttable.stamp.record_replaced", level: slog.LevelWarn},
	eventPanicHandlerPanicked: {name: "bolttable.panic_handler.panicked", level: slog.LevelError, fields: []string{fieldCode, fieldRev, fieldLabel, "trace"}},
	eventFenceCauseDropped:    {name: "bolttable.fence.cause_dropped", level: slog.LevelWarn, fields: []string{fieldCode}},
	eventPinLeaked:            {name: "bolttable.pin.leaked", level: slog.LevelWarn, fields: []string{fieldLabel, "age"}},
	eventResetPending:         {name: "bolttable.reset.pending", level: slog.LevelWarn, fields: []string{"table_id", fieldCode}},
	eventRetiredDeleted:       {name: "bolttable.retired.deleted", level: slog.LevelInfo, fields: []string{"rows"}},
	eventRetiredRetried:       {name: "bolttable.retired.retried", level: slog.LevelWarn, fields: []string{fieldErrorType}},
	eventRetiredStopped:       {name: "bolttable.retired.stopped", level: slog.LevelError, fields: []string{fieldErrorType}},
	eventChangelogDamaged:     {name: "bolttable.changelog.damaged", level: slog.LevelWarn, fields: []string{fieldRev}},
	eventFileReachable:        {name: "bolttable.file.reachable", level: slog.LevelWarn, fields: []string{"file", "reach"}},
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

// errorType answers the Go name of the module's typed error or sentinel
// err matches, the only form an error takes in a log field.
func errorType(err error) string {
	if _, ok := errors.AsType[*FileError](err); ok {
		return "FileError"
	}
	for _, s := range []struct {
		err  error
		name string
	}{{ErrCommit, "ErrCommit"}, {ErrInternal, "ErrInternal"}} {
		if errors.Is(err, s.err) {
			return s.name
		}
	}
	return "other"
}
