package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/internal/wirestand"
)

func TestNewAcceptsConfig(t *testing.T) {
	f := newFixture(t)
	c := f.config(t)
	c.maxArchive = 0
	s, err := newSnapshot(c)
	if err != nil {
		t.Fatal(err)
	}
	if s.c.maxArchive != defaultMaxArchive {
		t.Errorf("maxArchive = %d, want the 1 GiB default %d", s.c.maxArchive, int64(defaultMaxArchive))
	}
	if s.c.logger == nil || s.c.now == nil || s.c.fs == nil {
		t.Error("newSnapshot left a default unset: logger, now or fs")
	}
	if s.c.paths.Marker != filepath.Join(f.dir, "config", "import.marker") {
		t.Errorf("Marker = %q, want the default beside Accounts", s.c.paths.Marker)
	}
}

func TestNewRefusesConfig(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(t *testing.T, f *fixture, c *engineConfig)
		want string
	}{
		"app_empty":            {func(_ *testing.T, _ *fixture, c *engineConfig) { c.app = "" }, `app "" is not in the code grammar`},
		"app_grammar":          {func(_ *testing.T, _ *fixture, c *engineConfig) { c.app = "Media-App" }, `app "Media-App" is not in the code grammar`},
		"app_version_empty":    {func(_ *testing.T, _ *fixture, c *engineConfig) { c.appVersion = "" }, "no app version"},
		"data_schema_nil":      {func(_ *testing.T, _ *fixture, c *engineConfig) { c.data.schema = nil }, "the data file has no schema"},
		"accounts_schema_nil":  {func(_ *testing.T, _ *fixture, c *engineConfig) { c.accounts.schema = nil }, "the accounts file has no schema"},
		"settings_schema_nil":  {func(_ *testing.T, _ *fixture, c *engineConfig) { c.settings.schema = nil }, "the settings file has no schema"},
		"max_archive_negative": {func(_ *testing.T, _ *fixture, c *engineConfig) { c.maxArchive = -1 }, "max archive -1 is below 0"},
		"max_archive_over":     {func(_ *testing.T, _ *fixture, c *engineConfig) { c.maxArchive = ceilingMaxArchive + 1 }, "max archive 1099511627777 is above 1 TiB"},
		"spool_empty":          {func(_ *testing.T, _ *fixture, c *engineConfig) { c.spoolDir = "" }, "no spool directory"},
		"spool_missing": {func(_ *testing.T, f *fixture, c *engineConfig) {
			c.spoolDir = filepath.Join(f.dir, "absent")
		}, "spool directory"},
		"spool_open_to_group": {func(t *testing.T, f *fixture, c *engineConfig) {
			if err := os.Chmod(f.spool, 0o750); err != nil {
				t.Fatal(err)
			}
		}, "spool directory"},
		"spool_relative": {func(_ *testing.T, _ *fixture, c *engineConfig) { c.spoolDir = "spool" }, "spool directory"},
		"files_nil":      {func(_ *testing.T, _ *fixture, c *engineConfig) { c.files = nil }, "no Files"},
		"keys_nil":       {func(_ *testing.T, _ *fixture, c *engineConfig) { c.keys = nil }, "no keys"},
		"keys_typed_nil": {func(_ *testing.T, _ *fixture, c *engineConfig) { c.keys = (*fakeKeys)(nil) }, "no keys"},
		"quiescer_nil":   {func(_ *testing.T, _ *fixture, c *engineConfig) { c.quiet = []wirestand.Quiescer{nopQuiet, nil} }, "quiet entry 1 is nil"},
		"quiescer_typed_nil": {func(_ *testing.T, _ *fixture, c *engineConfig) {
			c.quiet = []wirestand.Quiescer{(*nilQuiescer)(nil)}
		}, "quiet entry 0 is nil"},
		"paths_refused": {func(_ *testing.T, _ *fixture, c *engineConfig) { c.paths.Settings = c.paths.Accounts }, "name one file"},
		"files_other_paths": {func(_ *testing.T, f *fixture, c *engineConfig) {
			c.files = &Files{paths: Paths{Data: filepath.Join(f.dir, "x.db"), Accounts: c.paths.Accounts, Settings: c.paths.Settings}}
		}, "Files holds the locks of other paths"},
		"reset_policy_beside_handle": {func(_ *testing.T, _ *fixture, c *engineConfig) {
			c.data.resetPolicy = bolttable.ResetPolicy{Keep: 1}
		}, "the data file sets a reset policy beside its handle"},
		"inspect_beside_handle": {func(_ *testing.T, _ *fixture, c *engineConfig) {
			c.data.inspect = func(*bolttable.ReadTx) error { return nil }
		}, "the data file sets an inspect beside its handle"},
		"files_serving_another": {func(t *testing.T, _ *fixture, c *engineConfig) {
			first := *c
			if _, err := newSnapshot(&first); err != nil {
				t.Fatal(err)
			}
		}, "Files serves another Snapshot"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			c := f.config(t)
			tc.edit(t, f, c)
			s, err := newSnapshot(c)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("newSnapshot = %v, %v; want an error containing %q", s != nil, err, tc.want)
			}
			if s != nil {
				t.Error("newSnapshot answered a Snapshot beside its refusal")
			}
		})
	}
	t.Run("joined", func(t *testing.T) {
		f := newFixture(t)
		c := f.config(t)
		c.app, c.keys, c.spoolDir = "", nil, ""
		_, err := newSnapshot(c)
		for _, want := range []string{"code grammar", "no keys", "no spool directory"} {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("newSnapshot = %v, want every refusal, %q among them", err, want)
			}
		}
	})
}

func TestNewRefusesHandleOfAnotherPath(t *testing.T) {
	for _, part := range partOrder {
		t.Run(part, func(t *testing.T) {
			f := newFixture(t)
			c := f.config(t)
			other := filepath.Join(f.dir, "other", part+".db")
			if err := os.Mkdir(filepath.Dir(other), 0o700); err != nil {
				t.Fatal(err)
			}
			l, err := bolttable.NewLive(other, schemaOf(part), bolttable.Options{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = l.Close() })
			c.part(part).live = l
			_, err = newSnapshot(c)
			want := "the " + part + " file's handle serves " + other
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("newSnapshot = %v, want an error containing %q", err, want)
			}
		})
	}
	t.Run("nil_handle_allowed", func(t *testing.T) {
		f := newFixture(t)
		c := f.config(t)
		for _, part := range partOrder {
			c.part(part).live = nil
		}
		if _, err := newSnapshot(c); err != nil {
			t.Errorf("newSnapshot with no handles = %v, want nil: a process that opens nothing", err)
		}
	})
}

// nopQuiet quiets nothing.
var nopQuiet = quiescerFunc(func(context.Context, quiet) (func(), error) { return func() {}, nil })

// nilQuiescer is a Quiescer whose nil pointer a config may carry.
type nilQuiescer struct{}

func (*nilQuiescer) Quiesce(context.Context, quiet) (func(), error) { return func() {}, nil }
