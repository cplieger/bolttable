package snapshot

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestPathsDefaults(t *testing.T) {
	t.Run("beside_accounts", func(t *testing.T) {
		f := newFixture(t)
		got, err := f.paths.resolve()
		if err != nil {
			t.Fatal(err)
		}
		config := filepath.Join(f.dir, "config")
		if want := filepath.Join(config, "import.marker"); got.Marker != want {
			t.Errorf("Marker = %q, want %q", got.Marker, want)
		}
		if want := filepath.Join(config, "import.kept"); got.Kept != want {
			t.Errorf("Kept = %q, want %q", got.Kept, want)
		}
		if got.Data != f.paths.Data || got.Accounts != f.paths.Accounts || got.Settings != f.paths.Settings {
			t.Errorf("live paths = %+v, want those given, %+v", got, f.paths)
		}
	})
	t.Run("given_kept", func(t *testing.T) {
		f := newFixture(t)
		p := f.paths
		p.Marker = filepath.Join(f.dir, "state", "m")
		p.Kept = filepath.Join(f.dir, "state", "k")
		got, err := p.resolve()
		if err != nil {
			t.Fatal(err)
		}
		if got.Marker != p.Marker || got.Kept != p.Kept {
			t.Errorf("Marker, Kept = %q, %q; want those given", got.Marker, got.Kept)
		}
	})
	t.Run("relative_made_absolute", func(t *testing.T) {
		p := Paths{Data: "data/product.db", Accounts: "accounts.db", Settings: "./settings.db"}
		got, err := p.resolve()
		if err != nil {
			t.Fatal(err)
		}
		for name, path := range map[string]string{"data": got.Data, "accounts": got.Accounts, "settings": got.Settings, "marker": got.Marker, "kept": got.Kept} {
			if !filepath.IsAbs(path) || filepath.Clean(path) != path {
				t.Errorf("%s = %q, want an absolute clean path", name, path)
			}
		}
		if abs, _ := filepath.Abs("settings.db"); got.Settings != abs {
			t.Errorf("Settings = %q, want %q", got.Settings, abs)
		}
	})
}

func TestPathsRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(p *Paths)
		want string
	}{
		"empty_data":           {func(p *Paths) { p.Data = "" }, `data path "" names no file`},
		"dot_settings":         {func(p *Paths) { p.Settings = "." }, `settings path "." names no file`},
		"dotdot_accounts":      {func(p *Paths) { p.Accounts = "/srv/.." }, `accounts path "/srv/.." names no file`},
		"trailing_separator":   {func(p *Paths) { p.Data = "/srv/data/" }, `data path "/srv/data/" names no file`},
		"marker_names_no_file": {func(p *Paths) { p.Marker = "/srv/state/" }, `marker path "/srv/state/" names no file`},
		"two_parts_one_file":   {func(p *Paths) { p.Settings = p.Accounts }, "the accounts file and the settings file name one file"},
		"part_on_staged_name":  {func(p *Paths) { p.Data = p.Settings + ".import" }, "the staged settings file and the data file name one file"},
		"marker_on_live":       {func(p *Paths) { p.Marker = p.Data }, "the data file and the marker name one file"},
		"marker_on_staged":     {func(p *Paths) { p.Marker = p.Settings + ".import" }, "the staged settings file and the marker name one file"},
		"kept_on_pre_import":   {func(p *Paths) { p.Kept = p.Accounts + ".pre-import" }, "the kept accounts file and the kept record name one file"},
		"kept_on_lock":         {func(p *Paths) { p.Kept = p.Data + ".lock" }, "the data file's lock and the kept record name one file"},
		"marker_is_kept":       {func(p *Paths) { p.Marker, p.Kept = "/srv/rec", "/srv/rec" }, "the marker and the kept record name one file"},
	} {
		t.Run(name, func(t *testing.T) {
			p := Paths{Data: "/srv/data/product.db", Accounts: "/srv/config/accounts.db", Settings: "/srv/config/settings.db"}
			tc.edit(&p)
			got, err := p.resolve()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("resolve = %+v, %v; want an error containing %q", got, err, tc.want)
			}
		})
	}
}
