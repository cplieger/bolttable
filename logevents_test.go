package bolttable_test

import (
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

var eventRows = map[string]bolttable.LogEventRow{
	"bolttable.ended.left":           {Level: slog.LevelError, Fields: []string{"error"}},
	"bolttable.file.readable_by_all": {Level: slog.LevelWarn, Fields: []string{"file"}},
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
