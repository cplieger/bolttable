package settingstore

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

// refuses opens c and wants an error naming want.
func refuses[D any](t *testing.T, c *engineConfig[D], want string) {
	t.Helper()
	s, err := open(c)
	if err == nil {
		t.Fatalf("open accepted the config, want a refusal naming %q", want)
	}
	if s != nil {
		t.Error("open answered a store beside its refusal")
	}
	if !strings.Contains(err.Error(), want) {
		t.Errorf("open = %v, want it to name %q", err, want)
	}
}

func step(raw json.RawMessage) (json.RawMessage, error) { return raw, nil }

type mapSecretDoc struct {
	Arr struct {
		Keys map[string]Secret `json:"keys"`
	} `json:"arr"`
}

type mapStructSecretDoc struct {
	Arr struct {
		Hosts map[string]struct {
			Key Secret `json:"key"`
		} `json:"hosts"`
	} `json:"arr"`
}

type listNoIDDoc struct {
	Arr struct {
		Indexers []struct {
			Name string `json:"name"`
			Key  Secret `json:"key"`
		} `json:"indexers"`
	} `json:"arr"`
}

type secretListDoc struct {
	Arr struct {
		Keys []Secret `json:"keys"`
	} `json:"arr"`
}

type badAddressDoc struct {
	Arr struct {
		Key Secret `json:"key" settings:"address=url"`
	} `json:"arr"`
}

type tagOnPlainDoc struct {
	Arr struct {
		URL string `json:"url" settings:"address=host"`
	} `json:"arr"`
}

type pointerSecretDoc struct {
	Arr struct {
		Key *Secret `json:"key"`
	} `json:"arr"`
}

type plainDoc struct {
	Arr struct {
		URL string `json:"url"`
	} `json:"arr"`
}

type f32 struct {
	A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V, W, X, Y, Z, AA, AB, AC, AD, AE, AF int
}

type wideDoc struct {
	Wide struct {
		A, B, C, D, E, F, G, H, I, J, K, L, M, N, O, P, Q, R, S, T, U, V, W, X, Y, Z, AA, AB, AC, AD, AE, AF, AG f32
	} `json:"wide"`
}

func plainConfig[D any](t *testing.T, sections ...string) *engineConfig[D] {
	t.Helper()
	base, _ := testConfig(t)
	c := &engineConfig[D]{name: base.name, kind: base.kind, source: base.source, version: 1, live: base.live, seal: base.seal}
	c.defaults = func() D { var d D; return d }
	for _, s := range sections {
		c.sections = append(c.sections, sectionSpec[D]{name: s})
	}
	return c
}

func TestOpenRefusesConfig(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(c *engineConfig[testDoc])
		want string
	}{
		"name_outside_the_code_grammar": {func(c *engineConfig[testDoc]) { c.name = "Settings" }, `name "Settings"`},
		"empty_name":                    {func(c *engineConfig[testDoc]) { c.name = "" }, `name ""`},
		"kind_outside_the_code_grammar": {func(c *engineConfig[testDoc]) { c.kind = "settings-kind" }, `kind "settings-kind"`},
		"kind_over_32_bytes":            {func(c *engineConfig[testDoc]) { c.kind = strings.Repeat("k", 33) }, "kind"},
		"source_outside_its_grammar":    {func(c *engineConfig[testDoc]) { c.source = "9store" }, `source "9store"`},
		"version_below_one":             {func(c *engineConfig[testDoc]) { c.version = 0 }, "version 0"},
		"upgrade_key_below_one": {func(c *engineConfig[testDoc]) {
			c.version = 2
			c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){0: step}
		}, "upgrade from version 0"},
		"nil_upgrade_step": {func(c *engineConfig[testDoc]) {
			c.version = 2
			c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: nil}
		}, "upgrade from version 1 is nil"},
		"nil_defaults": {func(c *engineConfig[testDoc]) { c.defaults = nil }, "no defaults"},
		"no_section":   {func(c *engineConfig[testDoc]) { c.sections = nil }, "no section"},
		"nil_live":     {func(c *engineConfig[testDoc]) { c.live = nil }, "no handle"},
		"over_64_sections": {func(c *engineConfig[testDoc]) {
			for i := range 63 {
				c.sections = append(c.sections, sectionSpec[testDoc]{name: fmt.Sprintf("extra%d", i)})
			}
		}, "65 sections"},
		"section_name_outside_the_code_grammar": {func(c *engineConfig[testDoc]) { c.sections[0].name = "Arr" }, `section "Arr"`},
		"repeated_section": {func(c *engineConfig[testDoc]) {
			c.sections = append(c.sections, sectionSpec[testDoc]{name: "arr"})
		}, `section "arr" is named twice`},
		"section_naming_no_member": {func(c *engineConfig[testDoc]) {
			c.sections = append(c.sections, sectionSpec[testDoc]{name: "missing"})
		}, `section "missing" names no top-level member`},
		"member_no_section_names":  {func(c *engineConfig[testDoc]) { c.sections = c.sections[:1] }, `member "library" is in no section`},
		"env_path_naming_no_field": {func(c *engineConfig[testDoc]) { c.env = map[string]string{"arr.nope": "ARR_NOPE"} }, `environment path "arr.nope"`},
		"env_path_into_a_list":     {func(c *engineConfig[testDoc]) { c.env = map[string]string{"arr.indexers.key": "K"} }, `environment path "arr.indexers.key"`},
		"env_path_inside_another": {func(c *engineConfig[testDoc]) {
			c.env = map[string]string{"library": "LIBRARY", "library.port": "LIB_PORT"}
		}, `environment path "library.port" is inside "library"`},
		"env_variable_without_a_name":        {func(c *engineConfig[testDoc]) { c.env = map[string]string{"arr.url": ""} }, `environment path "arr.url" names no variable`},
		"boot_only_path_naming_no_field":     {func(c *engineConfig[testDoc]) { c.sections[1].bootOnly = []string{"library.nope"} }, `boot-only path "library.nope"`},
		"boot_only_path_outside_its_section": {func(c *engineConfig[testDoc]) { c.sections[0].bootOnly = []string{"library.port"} }, `boot-only path "library.port" is outside section "arr"`},
		"migration_without_remove_in": {func(c *engineConfig[testDoc]) {
			c.migrate = &Migration[testDoc]{From: "v2", Read: func() (testDoc, bool, error) { return testDoc{}, false, nil }}
		}, "RemoveIn"},
		"migration_without_read":   {func(c *engineConfig[testDoc]) { c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4"} }, "migration has no Read"},
		"seal_nil_beside_a_secret": {func(c *engineConfig[testDoc]) { c.seal = nil }, "no sealer"},
		"derive_without_a_handle": {func(c *engineConfig[testDoc]) {
			c.derive = &deriveSpec[testDoc]{run: func(context.Context, *testDoc, *testDoc, tag) error { return nil }}
		}, "derive has no handle"},
		"derive_on_the_settings_handle": {func(c *engineConfig[testDoc]) {
			c.derive = &deriveSpec[testDoc]{live: c.live, run: func(context.Context, *testDoc, *testDoc, tag) error { return nil }}
		}, "derive's handle is the settings handle"},
		"derive_without_a_run": {func(c *engineConfig[testDoc]) {
			c.derive = &deriveSpec[testDoc]{live: newProduct(t, filepath.Join(t.TempDir(), "data.db")).live}
		}, "derive has no run"},
		"audit_nil_with_another_table": {func(c *engineConfig[testDoc]) {
			ns := bolttable.Must(bolttable.NewSchema("other").Namespace("other"))
			c.table = bolttable.Must(bolttable.Define(ns, 1, "doc", stringKey{}, rawValue{}, bolttable.TableOptions{}))
		}, "no audit"},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := testConfig(t)
			tc.edit(c)
			refuses(t, c, tc.want)
		})
	}
	t.Run("secret_in_map", func(t *testing.T) {
		refuses(t, plainConfig[mapSecretDoc](t, "arr"), "a secret at arr.keys is reachable through a map")
		refuses(t, plainConfig[mapStructSecretDoc](t, "arr"), "a secret at arr.hosts is reachable through a map")
	})
	t.Run("secret_list_without_id", func(t *testing.T) {
		refuses(t, plainConfig[listNoIDDoc](t, "arr"), "the list at arr.indexers holds a secret")
		refuses(t, plainConfig[secretListDoc](t, "arr"), "the list at arr.keys holds a secret")
	})
	t.Run("seal_nil_beside_a_pointer_secret", func(t *testing.T) {
		c := plainConfig[pointerSecretDoc](t, "arr")
		c.seal = nil
		refuses(t, c, "no sealer")
	})
	t.Run("address_naming_no_member", func(t *testing.T) {
		refuses(t, plainConfig[badAddressDoc](t, "arr"), `the address "url" of the secret at arr.key`)
	})
	t.Run("settings_tag_on_a_plain_member", func(t *testing.T) {
		refuses(t, plainConfig[tagOnPlainDoc](t, "arr"), "arr.url is on a member that is not a Secret")
	})
	t.Run("over_1024_fields", func(t *testing.T) {
		refuses(t, plainConfig[wideDoc](t, "wide"), "1090 fields")
	})
	t.Run("document_not_a_struct", func(t *testing.T) {
		refuses(t, plainConfig[map[string]int](t, "arr"), "is not a struct")
	})
	t.Run("every_fault_named_at_once", func(t *testing.T) {
		c, _ := testConfig(t)
		c.name, c.version = "Bad", 0
		_, err := open(c)
		if err == nil || !strings.Contains(err.Error(), `name "Bad"`) || !strings.Contains(err.Error(), "version 0") {
			t.Errorf("open = %v, want both faults named", err)
		}
	})
	t.Run("valid_configs_open", func(t *testing.T) {
		c, _ := testConfig(t)
		c.env = map[string]string{"arr.url": "ARR_URL", "arr.api_key": "ARR_KEY", "library": "LIBRARY"}
		c.table = documentTable
		if _, err := open(c); err != nil {
			t.Errorf("open of a valid config = %v", err)
		}
		p := plainConfig[plainDoc](t, "arr")
		p.seal = nil
		if _, err := open(p); err != nil {
			t.Errorf("open of a document with no secret and no sealer = %v", err)
		}
		other, _ := testConfig(t)
		ns := bolttable.Must(bolttable.NewSchema("other").Namespace("other"))
		other.table = bolttable.Must(bolttable.Define(ns, 1, "doc", stringKey{}, rawValue{}, bolttable.TableOptions{}))
		other.audit = func(*bolttable.Tx, Entry) error { return nil }
		if _, err := open(other); err != nil {
			t.Errorf("open over another file's table with an audit function = %v", err)
		}
		derived, _ := testConfig(t)
		derived.derive = &deriveSpec[testDoc]{
			live: newProduct(t, filepath.Join(t.TempDir(), "data.db")).live,
			run:  func(context.Context, *testDoc, *testDoc, tag) error { return nil },
		}
		startStore(t, derived)
	})
}

func TestOpenRefusesUpgradeKeyAtOrAboveVersion(t *testing.T) {
	for _, key := range []int{2, 3} {
		t.Run(fmt.Sprintf("key_%d", key), func(t *testing.T) {
			c, _ := testConfig(t)
			c.version = 2
			c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: step, key: step}
			refuses(t, c, fmt.Sprintf("upgrade from version %d is at or above version 2", key))
		})
	}
	t.Run("key_below_version", func(t *testing.T) {
		c, _ := testConfig(t)
		c.version = 2
		c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: step}
		if _, err := open(c); err != nil {
			t.Errorf("open = %v, want an upgrade from 1 under version 2 accepted", err)
		}
	})
}

func TestMigrationWithoutRemoveInRefused(t *testing.T) {
	read := func() (testDoc, bool, error) { return testDoc{}, false, nil }
	c, _ := testConfig(t)
	c.migrate = &Migration[testDoc]{From: "v2", Read: read}
	refuses(t, c, "migration from v2 has no RemoveIn release")
	ok, _ := testConfig(t)
	ok.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: read}
	if _, err := open(ok); err != nil {
		t.Errorf("open with a RemoveIn release = %v", err)
	}
}
