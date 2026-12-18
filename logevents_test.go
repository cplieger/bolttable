package bolttable_test

import (
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// eventRows is the log-event table of package bolttable: each event's
// level and its fields beyond part. A unit that lands an event appends its
// row from its own test file's init function, in a file with no build
// constraint, since the package declares every event on every OS.
var eventRows = map[string]bolttable.LogEventRow{
	"bolttable.entry.left":       {Level: slog.LevelWarn, Fields: []string{"code"}},
	"bolttable.file.reachable":   {Level: slog.LevelWarn, Fields: []string{"file", "reach"}},
	"bolttable.work.sync_failed": {Level: slog.LevelWarn, Fields: []string{"error_type"}},
}

var eventName = regexp.MustCompile(`^bolttable\.[a-z_]+\.[a-z_]+$`)

func TestLogEventsAreTheTable(t *testing.T) {
	got := map[string]bolttable.LogEventRow{}
	for _, e := range bolttable.LogEventTable() {
		if !eventName.MatchString(e.Name) {
			t.Errorf("event %q is not bolttable.<object>.<event>", e.Name)
		}
		if _, dup := got[e.Name]; dup {
			t.Errorf("event %q is in the table twice", e.Name)
		}
		got[e.Name] = e
	}
	for _, name := range slices.Sorted(maps.Keys(eventRows)) {
		want := eventRows[name]
		e, ok := got[name]
		switch {
		case !ok:
			t.Errorf("event %q is missing", name)
		case e.Level != want.Level || !slices.Equal(e.Fields, want.Fields):
			t.Errorf("event %q has level %v and fields %v, want %v and %v", name, e.Level, e.Fields, want.Level, want.Fields)
		}
	}
	for name := range got {
		if _, ok := eventRows[name]; !ok {
			t.Errorf("event %q has no row", name)
		}
	}
}
