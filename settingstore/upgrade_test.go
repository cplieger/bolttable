package settingstore

import (
	"bytes"
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

// legacyRow is a schema 1 row: the document's library section was then
// legacy, whose listen member is now library.port, and library.ceiling did
// not exist. The marks hold one path the upgrade keeps and one it removes.
func legacyRow(t *testing.T) string {
	t.Helper()
	apiKey, err := newFakeSealer("a").SealAtRest("bolttable/settingstore/settings", []byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	return `{"schema":1,"revision":5,"sections":{"arr":3,"legacy":2},"changed":` + changedAt("arr", "legacy") +
		`,"marks":{"arr.url":"host","legacy.listen":"host"},"components":{"host":{"label":"host","kind":"host"}},` +
		`"document":{"arr":{"url":"http://arr.local","api_key":"` + apiKey + `","indexers":[]},"legacy":{"listen":7000}}}`
}

// upgradedRow is legacyRow after its upgrade to schema.
func upgradedRow(t *testing.T, schema int) string {
	t.Helper()
	apiKey, err := newFakeSealer("a").SealAtRest("bolttable/settingstore/settings", []byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	return `{"schema":` + strconv.Itoa(schema) + `,"revision":5,"sections":{"arr":3,"library":1},"changed":` + changedAt("arr", "library") +
		`,"marks":{"arr.url":"host"},"components":{"host":{"label":"host","kind":"host"}},` +
		`"document":{"arr":{"url":"http://arr.local","api_key":"` + apiKey + `","indexers":[]},"library":{"port":7000,"ceiling":4}}}`
}

// rewrite answers doc with fn applied to its top-level members.
func rewrite(doc json.RawMessage, fn func(map[string]any)) (json.RawMessage, error) {
	var m map[string]any
	if err := jsonv2.Unmarshal(doc, &m); err != nil {
		return nil, err
	}
	fn(m)
	return jsonv2.Marshal(m)
}

// legacyStep takes legacyRow's document to the current shape.
func legacyStep(doc json.RawMessage) (json.RawMessage, error) {
	return rewrite(doc, func(m map[string]any) {
		legacy, _ := m["legacy"].(map[string]any)
		m["library"] = map[string]any{"port": legacy["listen"], "ceiling": 4}
		delete(m, "legacy")
	})
}

// copies lists the names beside the file at path that start with its
// copies' prefix.
func copies(t *testing.T, path string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), filepath.Base(path)+".v") {
			names = append(names, e.Name())
		}
	}
	return names
}

// upgradeConfig is a schema 2 build over the settings file at path, its
// one step legacyStep.
func upgradeConfig(t *testing.T, path string) *engineConfig[testDoc] {
	t.Helper()
	c, _ := testConfigAt(t, path)
	c.version = 2
	c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: legacyStep}
	return c
}

func TestUpgradeV1UnderV2(t *testing.T) {
	t.Run("once", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, legacyRow(t))
		c := upgradeConfig(t, path)
		var logs bytes.Buffer
		c.logger = slog.New(slog.NewTextHandler(&logs, nil))
		var next, prev testDoc
		c.sections[1].validate = func(_ context.Context, _ *bolttable.ReadTx, n, p *testDoc) []fieldError {
			next, prev = cloneDoc(n), cloneDoc(p)
			return nil
		}
		s := openStore(t, c)
		if next.Library.Port != 7000 || prev.Library.Port != 8080 {
			t.Errorf("validator ports next %d, prev %d; want the upgraded 7000 and the defaults' 8080", next.Library.Port, prev.Library.Port)
		}
		if v, ok := next.Arr.APIKey.Value(); !ok || v.Reveal() != "hunter2" {
			t.Errorf("validator's APIKey.Value() = %q, %v; want the stored secret opened", v.Reveal(), ok)
		}
		cur := s.Current()
		if cur.Document.Library.Port != 7000 || cur.Document.Library.Ceiling != 4 || cur.Revision != 5 {
			t.Errorf("Current = %+v at revision %d, want the upgraded document at 5", cur.Document, cur.Revision)
		}
		wantTags(t, s, c.live, map[string]uint64{"arr": 3, "library": 1})
		if want := map[string]string{"arr.url": "host"}; !maps.Equal(cur.RestartPending, want) {
			t.Errorf("RestartPending = %v, want %v", cur.RestartPending, want)
		}
		line := logs.String()
		if strings.Count(line, "\n") != 1 || !strings.Contains(line, "level=INFO") || !strings.Contains(line, "from=1") ||
			!strings.Contains(line, "to=2") || !strings.Contains(line, path+".v1") {
			t.Errorf("log = %q, want one INFO line naming schemas 1 and 2 and the copy", line)
		}
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		raw, _, entries := fileState(t, path)
		sameRow(t, raw, upgradedRow(t, 2))
		if len(entries) != 1 || entries[0].Op != "upgrade" || entries[0].From != 1 || entries[0].To != 2 ||
			entries[0].Revision != 5 || entries[0].At.IsZero() {
			t.Errorf("audit = %+v, want one upgrade entry from 1 to 2 at revision 5", entries)
		}

		again, _ := testConfigAt(t, path)
		again.version = 2
		steps := 0
		again.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: func(doc json.RawMessage) (json.RawMessage, error) {
			steps++
			return legacyStep(doc)
		}}
		s = openStore(t, again)
		if steps != 0 {
			t.Errorf("the second open ran %d steps, want none", steps)
		}
		if got := s.Current().Document.Library.Port; got != 7000 {
			t.Errorf("reopened port = %d, want 7000", got)
		}
		_ = again.live.Close()
		if _, _, entries := fileState(t, path); len(entries) != 1 {
			t.Errorf("audit after the second open = %+v, want the one upgrade entry", entries)
		}
	})
	t.Run("chain", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, legacyRow(t))
		c, _ := testConfigAt(t, path)
		c.version = 3
		var ran []int
		c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){
			1: func(doc json.RawMessage) (json.RawMessage, error) {
				ran = append(ran, 1)
				return rewrite(doc, func(m map[string]any) { m["middle"] = m["legacy"]; delete(m, "legacy") })
			},
			2: func(doc json.RawMessage) (json.RawMessage, error) {
				ran = append(ran, 2)
				return rewrite(doc, func(m map[string]any) {
					middle, _ := m["middle"].(map[string]any)
					m["library"] = map[string]any{"port": middle["listen"], "ceiling": 4}
					delete(m, "middle")
				})
			},
		}
		openStore(t, c)
		if !slices.Equal(ran, []int{1, 2}) {
			t.Errorf("steps ran %v, want [1 2]", ran)
		}
		_ = c.live.Close()
		raw, _, entries := fileState(t, path)
		sameRow(t, raw, upgradedRow(t, 3))
		if len(entries) != 1 || entries[0].From != 1 || entries[0].To != 3 {
			t.Errorf("audit = %+v, want one upgrade entry from 1 to 3", entries)
		}
		if got := copies(t, path); !slices.Equal(got, []string{"settings.db.v1"}) {
			t.Errorf("copies = %q, want settings.db.v1", got)
		}
	})
}

func TestMissingUpgradeStepIsFormat(t *testing.T) {
	for name, tc := range map[string]struct {
		upgrades map[int]func(json.RawMessage) (json.RawMessage, error)
		version  int
	}{
		"no_step":     {version: 2},
		"middle_step": {version: 3, upgrades: map[int]func(json.RawMessage) (json.RawMessage, error){2: legacyStep}},
		"first_step":  {version: 3, upgrades: map[int]func(json.RawMessage) (json.RawMessage, error){1: legacyStep}},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			raw := legacyRow(t)
			putRow(t, path, raw)
			c, _ := testConfigAt(t, path)
			c.version, c.upgrades = tc.version, tc.upgrades
			openFails(t, c, "format")
			_ = c.live.Close()
			unchanged(t, path, raw)
			if got := copies(t, path); len(got) != 0 {
				t.Errorf("copies = %q, want none", got)
			}
		})
	}
}

func TestRefusedStepWritesNoCopy(t *testing.T) {
	errStep := errors.New("the step refuses")
	refuse := func(context.Context, *bolttable.ReadTx, *testDoc, *testDoc) []fieldError {
		return []fieldError{{Path: "library.port", Code: "out_of_range"}}
	}
	for name, tc := range map[string]struct {
		step     func(json.RawMessage) (json.RawMessage, error)
		validate func(context.Context, *bolttable.ReadTx, *testDoc, *testDoc) []fieldError
		want     error
	}{
		"step_error": {step: func(json.RawMessage) (json.RawMessage, error) { return nil, errStep }, want: errStep},
		"not_json":   {step: func(json.RawMessage) (json.RawMessage, error) { return json.RawMessage(`{`), nil }},
		"unknown_member": {step: func(doc json.RawMessage) (json.RawMessage, error) {
			return rewrite(doc, func(m map[string]any) { m["library"] = map[string]any{"port": 1, "ceiling": 1, "extra": 1} })
		}},
		"case_variant": {step: func(doc json.RawMessage) (json.RawMessage, error) {
			return rewrite(doc, func(m map[string]any) {
				delete(m, "legacy")
				m["Library"] = map[string]any{"port": 1, "ceiling": 1}
			})
		}},
		"refused_document": {step: legacyStep, validate: refuse},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			raw := legacyRow(t)
			putRow(t, path, raw)
			c := upgradeConfig(t, path)
			c.upgrades[1] = tc.step
			c.sections[1].validate = tc.validate
			err := openFails(t, c, "format")
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("Open = %v, want the step's error wrapped", err)
			}
			_ = c.live.Close()
			unchanged(t, path, raw)
			if got := copies(t, path); len(got) != 0 {
				t.Errorf("copies = %q, want none", got)
			}
		})
	}
}

func TestUpgradedDocumentOverBoundIsFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	raw := legacyRow(t)
	putRow(t, path, raw)
	c := upgradeConfig(t, path)
	c.upgrades[1] = func(doc json.RawMessage) (json.RawMessage, error) {
		doc, err := legacyStep(doc)
		if err != nil {
			return nil, err
		}
		return rewrite(doc, func(m map[string]any) {
			m["arr"].(map[string]any)["url"] = strings.Repeat("a", maxDocument)
		})
	}
	openFails(t, c, "format")
	_ = c.live.Close()
	unchanged(t, path, raw)
	if got := copies(t, path); len(got) != 0 {
		t.Errorf("copies = %q, want none", got)
	}
}

// v1File writes a schema 1 settings file at path through a v1 build, with
// its defaults' audit entry, and answers its row and entries.
func v1File(t *testing.T, path string) (raw []byte, entries []Entry) {
	t.Helper()
	c, _ := testConfigAt(t, path)
	openStore(t, c)
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	raw, _, entries = fileState(t, path)
	return raw, entries
}

// ceilingStep is an upgrade from a v1 file of the same shape that sets the
// ceiling to 9.
func ceilingStep(doc json.RawMessage) (json.RawMessage, error) {
	return rewrite(doc, func(m map[string]any) {
		lib, _ := m["library"].(map[string]any)
		lib["ceiling"] = 9
	})
}

// ceilingConfig is a schema 2 build whose step is ceilingStep.
func ceilingConfig(t *testing.T, path string) *engineConfig[testDoc] {
	t.Helper()
	c, _ := testConfigAt(t, path)
	c.version = 2
	c.upgrades = map[int]func(json.RawMessage) (json.RawMessage, error){1: ceilingStep}
	return c
}

// sameFile wants the settings file at path to hold raw and entries.
func sameFile(t *testing.T, path string, raw []byte, entries []Entry) {
	t.Helper()
	got, found, gotEntries := fileState(t, path)
	if !found || !bytes.Equal(got, raw) {
		t.Errorf("%s row = %s (found %v), want %s", filepath.Base(path), got, found, raw)
	}
	if len(gotEntries) != len(entries) {
		t.Fatalf("%s audit = %+v, want %+v", filepath.Base(path), gotEntries, entries)
	}
	for i := range entries {
		if !gotEntries[i].At.Equal(entries[i].At) || gotEntries[i].Op != entries[i].Op || gotEntries[i].Revision != entries[i].Revision {
			t.Errorf("%s audit[%d] = %+v, want %+v", filepath.Base(path), i, gotEntries[i], entries[i])
		}
	}
}

func TestUpgradeKeepsCopy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	before, entries := v1File(t, path)
	c := ceilingConfig(t, path)
	s := openStore(t, c)
	if got := s.Current().Document.Library.Ceiling; got != 9 {
		t.Errorf("ceiling = %d, want the upgraded 9", got)
	}
	_ = c.live.Close()
	sameFile(t, path+".v1", before, entries)
	info, err := os.Stat(path + ".v1")
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("copy mode = %v, want 0600", perm)
	}
	if got := copies(t, path); !slices.Equal(got, []string{"settings.db.v1"}) {
		t.Errorf("copies = %q, want settings.db.v1 alone", got)
	}
}

func TestUpgradeCopyReplacedOnlyWhenComplete(t *testing.T) {
	errBackup := errors.New("the copy fails")
	t.Run("leftover_next_removed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		before, entries := v1File(t, path)
		if err := os.WriteFile(path+".v1.next", []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
		c := ceilingConfig(t, path)
		openStore(t, c)
		_ = c.live.Close()
		sameFile(t, path+".v1", before, entries)
		if got := copies(t, path); !slices.Equal(got, []string{"settings.db.v1"}) {
			t.Errorf("copies = %q, want settings.db.v1 alone", got)
		}
	})
	t.Run("failed_copy_keeps_earlier", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		before, entries := v1File(t, path)
		if err := os.WriteFile(path+".v1", []byte("earlier"), 0o600); err != nil {
			t.Fatal(err)
		}
		swapBackup(t, func(context.Context, *bolttable.DB, string) error { return errBackup })
		c := ceilingConfig(t, path)
		if err := openFails(t, c, "unreadable"); !errors.Is(err, errBackup) {
			t.Errorf("Open = %v, want the copy's error wrapped", err)
		}
		_ = c.live.Close()
		sameFile(t, path, before, entries)
		if got, err := os.ReadFile(path + ".v1"); err != nil || string(got) != "earlier" {
			t.Errorf("earlier copy = %q, %v; want it kept", got, err)
		}
		if got := copies(t, path); !slices.Equal(got, []string{"settings.db.v1"}) {
			t.Errorf("copies = %q, want the earlier settings.db.v1 alone", got)
		}
	})
	t.Run("published_then_failed_retries", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		before, entries := v1File(t, path)
		swapBackup(t, func(ctx context.Context, db *bolttable.DB, to string) error {
			if err := db.Backup(ctx, to); err != nil {
				return err
			}
			return errBackup
		})
		c := ceilingConfig(t, path)
		openFails(t, c, "unreadable")
		_ = c.live.Close()
		sameFile(t, path, before, entries)
		if _, err := os.Stat(path + ".v1"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stat copy = %v, want no copy from a failed one", err)
		}
		backupFile = backupDB
		again := ceilingConfig(t, path)
		openStore(t, again)
		_ = again.live.Close()
		sameFile(t, path+".v1", before, entries)
		if got := copies(t, path); !slices.Equal(got, []string{"settings.db.v1"}) {
			t.Errorf("copies = %q, want settings.db.v1 alone", got)
		}
	})
}

// swapBackup makes fn the copy's backup until the test ends.
func swapBackup(t *testing.T, fn func(context.Context, *bolttable.DB, string) error) {
	t.Helper()
	backupFile = fn
	t.Cleanup(func() { backupFile = backupDB })
}

func TestOlderCopiesRemoved(t *testing.T) {
	stale := []string{"settings.db.v2", "settings.db.v3.next", "settings.db.v17"}
	kept := []string{"settings.db.vx", "settings.db.v1.bak", "settings.db.v2x", "settings.db.v02", "other.db.v2"}
	t.Run("removed", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "settings.db")
		before, entries := v1File(t, path)
		for _, name := range append(slices.Clone(stale), kept...) {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		c := ceilingConfig(t, path)
		openStore(t, c)
		_ = c.live.Close()
		sameFile(t, path+".v1", before, entries)
		for _, name := range stale {
			if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("stat %s = %v, want it removed", name, err)
			}
		}
		for _, name := range kept {
			if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
				t.Errorf("stat %s = %v, want it kept", name, err)
			}
		}
	})
	t.Run("removal_failure_refuses", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "settings.db")
		before, entries := v1File(t, path)
		if err := os.MkdirAll(filepath.Join(dir, "settings.db.v3", "held"), 0o700); err != nil {
			t.Fatal(err)
		}
		c := ceilingConfig(t, path)
		err := openFails(t, c, "unreadable")
		if !strings.Contains(err.Error(), "settings.db.v3") {
			t.Errorf("Open = %v, want the copy it could not remove named", err)
		}
		_ = c.live.Close()
		sameFile(t, path, before, entries)
	})
}
