package settingstore

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

// sameJSON fails unless got and want hold the same JSON value.
func sameJSON(t *testing.T, got []byte, want string) {
	t.Helper()
	var g, w any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("%s: %v", want, err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("row = %s, want %s", got, want)
	}
}

// openFails opens a store over c and wants the handle's open refused with
// class.
func openFails(t *testing.T, c *engineConfig[testDoc], class string) error {
	t.Helper()
	if _, err := open(c); err != nil {
		t.Fatal(err)
	}
	err := c.live.Open()
	if got, _ := bolttable.OpenFailure(err); got != class {
		t.Fatalf("Open = %v, class %q; want %q", err, got, class)
	}
	return err
}

// unchanged wants the file at path to hold raw as its row and no audit
// entry.
func unchanged(t *testing.T, path, raw string) {
	t.Helper()
	got, found, entries := fileState(t, path)
	if !found || string(got) != raw {
		t.Errorf("row = %s (found %v), want it left as %s", got, found, raw)
	}
	if len(entries) != 0 {
		t.Errorf("audit = %+v, want none", entries)
	}
}

func wantTags(t *testing.T, s *Store[testDoc], live *bolttable.Live, revs map[string]uint64) {
	t.Helper()
	want := map[string]tag{}
	for name, rev := range revs {
		want[name] = tag{open: openToken(live.Epoch()), rev: rev}
	}
	if got := s.Current().tags; !maps.Equal(got, want) {
		t.Errorf("tags = %v, want %v", got, want)
	}
}

func TestEmptyStoreWritesDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	cur := s.Current()
	if !reflect.DeepEqual(cur.Document, testDefaults()) {
		t.Errorf("Document = %+v, want the defaults", cur.Document)
	}
	if cur.Revision != 1 || len(cur.RestartPending) != 0 || len(cur.SetElsewhere) != 0 {
		t.Errorf("Current = revision %d, pending %v, elsewhere %v; want 1 and none", cur.Revision, cur.RestartPending, cur.SetElsewhere)
	}
	wantTags(t, s, c.live, map[string]uint64{"arr": 1, "library": 1})
	if s.Version() != 1 {
		t.Errorf("Version = %d, want 1", s.Version())
	}
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	raw, found, entries := fileState(t, path)
	if !found {
		t.Fatal("no row written")
	}
	sameRow(t, raw, storedRow(1, defaultDocument, `{}`))
	if len(entries) != 1 || entries[0].Op != "defaults" || entries[0].Revision != 1 || entries[0].At.IsZero() {
		t.Errorf("audit = %+v, want one defaults entry at revision 1", entries)
	}
}

func TestFirstDocumentOverBoundIsFormat(t *testing.T) {
	big := func() testDoc {
		d := testDefaults()
		d.Arr.URL = strings.Repeat("a", maxDocument)
		return d
	}
	for name, set := range map[string]func(*engineConfig[testDoc]){
		"defaults": func(c *engineConfig[testDoc]) { c.defaults = big },
		"migration": func(c *engineConfig[testDoc]) {
			c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: func() (testDoc, bool, error) { return big(), true, nil }}
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			c, _ := testConfigAt(t, path)
			set(c)
			openFails(t, c, "format")
			_ = c.live.Close()
			if raw, found, entries := fileState(t, path); found || len(entries) != 0 {
				t.Errorf("row %d bytes (found %v), audit %+v; want nothing written", len(raw), found, entries)
			}
		})
	}
}

func TestMigrationRunsOnceOnEmptyStore(t *testing.T) {
	migrated := func() testDoc {
		d := testDefaults()
		d.Arr.URL = "http://old.local"
		d.Arr.APIKey = NewSecret("old-key")
		d.Library.Port = 7000
		return d
	}
	t.Run("runs_once", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		reads := 0
		m := &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: func() (testDoc, bool, error) {
			reads++
			return migrated(), true, nil
		}}
		c, _ := testConfigAt(t, path)
		c.migrate = m
		s := openStore(t, c)
		if got := s.Current().Document; got.Arr.URL != "http://old.local" || got.Library.Port != 7000 {
			t.Errorf("Document = %+v, want the migrated one", got)
		}
		if v, ok := s.Current().Document.Arr.APIKey.Value(); !ok || v.Reveal() != "old-key" {
			t.Errorf("APIKey.Value() = %q, %v; want the migrated secret", v.Reveal(), ok)
		}
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		raw, _, entries := fileState(t, path)
		if bytes.Contains(raw, []byte("old-key")) {
			t.Errorf("row %s holds the secret's plaintext", raw)
		}
		if len(entries) != 1 || entries[0].Op != "migration" || entries[0].Revision != 1 {
			t.Errorf("audit = %+v, want one migration entry", entries)
		}
		again, _ := testConfigAt(t, path)
		again.migrate = m
		s = openStore(t, again)
		if reads != 1 {
			t.Errorf("Read ran %d times, want once", reads)
		}
		if got := s.Current().Document.Arr.URL; got != "http://old.local" {
			t.Errorf("reopened URL = %q, want the migrated one", got)
		}
	})
	t.Run("nothing_to_migrate", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: func() (testDoc, bool, error) { return testDoc{}, false, nil }}
		s := openStore(t, c)
		if !reflect.DeepEqual(s.Current().Document, testDefaults()) {
			t.Errorf("Document = %+v, want the defaults", s.Current().Document)
		}
		_ = c.live.Close()
		if _, _, entries := fileState(t, path); len(entries) != 1 || entries[0].Op != "defaults" {
			t.Errorf("audit = %+v, want one defaults entry", entries)
		}
	})
	t.Run("refused_is_format", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: func() (testDoc, bool, error) { return migrated(), true, nil }}
		var prevPort int
		c.sections[1].validate = func(_ context.Context, _ *bolttable.ReadTx, next, prev *testDoc) []fieldError {
			prevPort = prev.Library.Port
			if next.Library.Port < 8000 {
				return []fieldError{{Path: "library.port", Code: "out_of_range", Message: "below 8000"}}
			}
			return nil
		}
		err := openFails(t, c, "format")
		if !strings.Contains(err.Error(), "library.port") {
			t.Errorf("Open = %v, want the refused path named", err)
		}
		if prevPort != 8080 {
			t.Errorf("the validator's prev port = %d, want the defaults' 8080", prevPort)
		}
		_ = c.live.Close()
		if _, found, entries := fileState(t, path); found || len(entries) != 0 {
			t.Errorf("row found %v, audit %+v; want nothing written", found, entries)
		}
	})
	t.Run("read_error_is_unreadable", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		c, _ := testConfigAt(t, path)
		c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: func() (testDoc, bool, error) {
			return testDoc{}, false, os.ErrPermission
		}}
		if err := openFails(t, c, "unreadable"); !errors.Is(err, os.ErrPermission) {
			t.Errorf("Open = %v, want Read's error wrapped", err)
		}
		_ = c.live.Close()
		if _, found, _ := fileState(t, path); found {
			t.Error("a row was written")
		}
	})
}

func TestNewerSchemaIsNewer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	raw := storedRow(2, defaultDocument, `{}`)
	putRow(t, path, raw)
	c, _ := testConfigAt(t, path)
	err := openFails(t, c, "newer")
	if !errors.Is(err, bolttable.ErrNewerBuild) {
		t.Errorf("Open = %v, want ErrNewerBuild", err)
	}
	_ = c.live.Close()
	unchanged(t, path, raw)
}

func TestNoSchemaMemberIsFormat(t *testing.T) {
	for name, raw := range map[string]string{
		"no_schema":    `{"revision":1,"sections":{"arr":1,"library":1},"marks":{},"document":` + defaultDocument + `}`,
		"null_schema":  `{"schema":null,"revision":1,"sections":{"arr":1,"library":1},"marks":{},"document":` + defaultDocument + `}`,
		"not_json":     `{"schema":1,`,
		"no_document":  `{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"marks":{}}`,
		"row_an_array": `[1]`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			putRow(t, path, raw)
			c, _ := testConfigAt(t, path)
			openFails(t, c, "format")
			_ = c.live.Close()
			unchanged(t, path, raw)
		})
	}
}

func TestUnknownMemberIsFormat(t *testing.T) {
	for name, raw := range map[string]string{
		"document_member":         storedRow(1, `{"arr":{"url":"u","api_key":null,"indexers":[],"extra":1},"library":{"port":1,"ceiling":1}}`, `{}`),
		"top_level":               storedRow(1, `{"arr":{"url":"u","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1},"extra":{}}`, `{}`),
		"row_member":              `{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{},"components":{},"document":` + defaultDocument + `,"extra":1}`,
		"unknown_section":         `{"schema":1,"revision":1,"sections":{"arr":1,"library":1,"extra":1},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{},"components":{},"document":` + defaultDocument + `}`,
		"missing_section":         `{"schema":1,"revision":1,"sections":{"arr":1},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{},"components":{},"document":` + defaultDocument + `}`,
		"changed_missing_section": `{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"changed":{"arr":"2026-11-01T08:00:00Z"},"marks":{},"components":{},"document":` + defaultDocument + `}`,
		"undescribed_component":   `{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{"library.ceiling":"host:h1"},"components":{},"document":` + defaultDocument + `}`,
		"component_kind":          `{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{"library.ceiling":"host:h1"},"components":{"host:h1":{"label":"h1","kind":"reboot"}},"document":` + defaultDocument + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			putRow(t, path, raw)
			c, _ := testConfigAt(t, path)
			openFails(t, c, "format")
			_ = c.live.Close()
			unchanged(t, path, raw)
		})
	}
}

func TestDuplicateOrCaseVariantMemberIsFormat(t *testing.T) {
	for name, document := range map[string]string{
		"duplicate_member":   `{"arr":{"url":"a","url":"b","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`,
		"duplicate_section":  `{"arr":{"url":"a","api_key":null,"indexers":[]},"arr":{"url":"b"},"library":{"port":1,"ceiling":1}}`,
		"case_variant":       `{"arr":{"URL":"a","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`,
		"case_variant_top":   `{"Arr":{"url":"a","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`,
		"case_variant_added": `{"arr":{"url":"a","Url":"b","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":1}}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			raw := storedRow(1, document, `{}`)
			putRow(t, path, raw)
			c, _ := testConfigAt(t, path)
			openFails(t, c, "format")
			_ = c.live.Close()
			unchanged(t, path, raw)
		})
	}
}

// sealedDocument is a document whose two secrets are sealed under key.
func sealedDocument(t *testing.T, key string) string {
	t.Helper()
	f := newFakeSealer(key)
	purpose := "bolttable/settingstore/settings"
	apiKey, err := f.SealAtRest(purpose, []byte("hunter2"))
	if err != nil {
		t.Fatal(err)
	}
	idxKey, err := f.SealAtRest(purpose, []byte("k-one"))
	if err != nil {
		t.Fatal(err)
	}
	return `{"arr":{"url":"http://arr.local","api_key":"` + apiKey + `","indexers":[{"id":"a","key":"` + idxKey + `"}]},"library":{"port":8080,"ceiling":4}}`
}

func TestSecretUnreadableUnderOtherKey(t *testing.T) {
	for name, tc := range map[string]struct {
		seal       *fakeSealer
		unreadable []string
		stale      bool
	}{
		"other_key":    {seal: newFakeSealer("b"), unreadable: []string{"arr.api_key", "arr.indexers[0].key"}},
		"keyless":      {seal: &fakeSealer{fail: errors.New("no key")}, unreadable: []string{"arr.api_key", "arr.indexers[0].key"}},
		"same_key":     {seal: newFakeSealer("a")},
		"previous_key": {seal: &fakeSealer{key: "b", previous: "a"}, stale: true},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			putRow(t, path, storedRow(1, sealedDocument(t, "a"), `{}`))
			c, _ := testConfigAt(t, path)
			c.seal = tc.seal
			var logs bytes.Buffer
			c.logger = slog.New(slog.NewTextHandler(&logs, nil))
			s := openStore(t, c)
			doc := s.Current().Document
			if len(doc.Arr.Indexers) != 1 {
				t.Fatalf("Indexers = %+v, want the stored one", doc.Arr.Indexers)
			}
			key, keyOK := doc.Arr.APIKey.Value()
			idx, idxOK := doc.Arr.Indexers[0].Key.Value()
			if got := s.Unreadable(); !slices.Equal(got, tc.unreadable) {
				t.Errorf("Unreadable = %q, want %q", got, tc.unreadable)
			}
			if len(tc.unreadable) > 0 {
				if keyOK || idxOK || key.Reveal() != "" || idx.Reveal() != "" {
					t.Errorf("Value() = %q %v, %q %v; want both unreadable", key.Reveal(), keyOK, idx.Reveal(), idxOK)
				}
				if doc.Arr.APIKey.state != secretUnreadable {
					t.Errorf("APIKey state = %d, want unreadable", doc.Arr.APIKey.state)
				}
				if n := strings.Count(logs.String(), "\n"); n != 1 || !strings.Contains(logs.String(), "arr.api_key") || !strings.Contains(logs.String(), "arr.indexers[0].key") {
					t.Errorf("log = %q, want one line naming both paths", logs.String())
				}
			} else {
				if key.Reveal() != "hunter2" || idx.Reveal() != "k-one" || !keyOK || !idxOK {
					t.Errorf("Value() = %q %v, %q %v; want both opened", key.Reveal(), keyOK, idx.Reveal(), idxOK)
				}
				if doc.Arr.APIKey.stale != tc.stale {
					t.Errorf("APIKey stale = %v, want %v", doc.Arr.APIKey.stale, tc.stale)
				}
				if logs.Len() != 0 {
					t.Errorf("log = %q, want nothing", logs.String())
				}
			}
			for _, plain := range []string{"hunter2", "k-one"} {
				if strings.Contains(logs.String(), plain) {
					t.Errorf("log %q holds the plaintext %q", logs.String(), plain)
				}
			}
		})
	}
}

func TestFirstOpenClearsProcessMarksSwapKeeps(t *testing.T) {
	both := `{"library.port":"process","library.ceiling":"host:h1"}`
	path := filepath.Join(t.TempDir(), "settings.db")
	putRow(t, path, storedRow(1, defaultDocument, both))
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	if got := s.Current().RestartPending; !maps.Equal(got, map[string]string{"library.ceiling": "host:h1"}) {
		t.Errorf("RestartPending at the first open = %v, want only the host mark", got)
	}
	sameRow(t, liveRow(t, c.live), storedRow(1, defaultDocument, `{"library.ceiling":"host:h1"}`))

	staged := filepath.Join(filepath.Dir(path), "staged.db")
	putRow(t, staged, storedRow(1, defaultDocument, both))
	ch := s.Changed()
	if err := c.live.Swap(t.Context(), func() error { return os.Rename(staged, path) }); err != nil {
		t.Fatal(err)
	}
	if got := s.Current().RestartPending; !maps.Equal(got, map[string]string{"library.port": "process", "library.ceiling": "host:h1"}) {
		t.Errorf("RestartPending after a swap = %v, want both marks kept", got)
	}
	sameRow(t, liveRow(t, c.live), storedRow(1, defaultDocument, both))
	select {
	case <-ch:
	default:
		t.Error("Changed not closed by the swap's reopen")
	}

	// A process whose first open failed started without the file, so a
	// swap bringing one in is not its start.
	for name, broken := range map[string]func(t *testing.T, path string){
		"hook_refused": func(t *testing.T, path string) { putRow(t, path, storedRow(2, defaultDocument, `{}`)) },
		"file_damaged": func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte("not a bolt file"), 0o600); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run("swap_after_"+name+"_keeps", func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			broken(t, path)
			c, _ := testConfigAt(t, path)
			s := openStoreClosed(t, c)
			staged := filepath.Join(filepath.Dir(path), "staged.db")
			putRow(t, staged, storedRow(1, defaultDocument, both))
			if err := c.live.Swap(t.Context(), func() error { return os.Rename(staged, path) }); err != nil {
				t.Fatal(err)
			}
			if got := s.Current().RestartPending; !maps.Equal(got, map[string]string{"library.port": "process", "library.ceiling": "host:h1"}) {
				t.Errorf("RestartPending = %v, want both marks kept", got)
			}
		})
	}

	t.Run("second_open_keeps", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, storedRow(2, defaultDocument, `{}`))
		c, _ := testConfigAt(t, path)
		s := openStoreClosed(t, c)
		staged := filepath.Join(filepath.Dir(path), "staged.db")
		putRow(t, staged, storedRow(1, defaultDocument, both))
		if err := os.Rename(staged, path); err != nil {
			t.Fatal(err)
		}
		if err := c.live.Open(); err != nil {
			t.Fatal(err)
		}
		if got := s.Current().RestartPending; !maps.Equal(got, map[string]string{"library.port": "process", "library.ceiling": "host:h1"}) {
			t.Errorf("RestartPending = %v, want both marks kept: the first open was the start", got)
		}
	})

	t.Run("no_process_mark_writes_nothing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		raw := storedRow(1, defaultDocument, `{"library.ceiling":"host:h1"}`)
		putRow(t, path, raw)
		c, _ := testConfigAt(t, path)
		openStore(t, c)
		if got := liveRow(t, c.live); string(got) != raw {
			t.Errorf("row = %s, want it left as %s", got, raw)
		}
	})
}

func TestCurrentOnClosedHandleIsDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	putRow(t, path, storedRow(1, `{"arr":{"url":"http://stored.local","api_key":null,"indexers":[]},"library":{"port":9000,"ceiling":4}}`, `{"library.port":"host:h1"}`))
	c, _ := testConfigAt(t, path)
	c.env = map[string]string{"library.ceiling": "CEILING"}
	c.lookup = envOf(map[string]string{"CEILING": "9"})
	s, err := open(c)
	if err != nil {
		t.Fatal(err)
	}
	defaults := testDefaults()
	defaults.Library.Ceiling = 9
	closed := func(when string) {
		t.Helper()
		cur := s.Current()
		if !reflect.DeepEqual(cur.Document, defaults) || cur.Revision != 0 || cur.tags != nil || len(cur.RestartPending) != 0 {
			t.Errorf("Current %s = %+v, want the defaults with the environment, revision 0, no tags or marks", when, cur)
		}
		if want := map[string]string{"library.ceiling": "CEILING"}; !maps.Equal(cur.SetElsewhere, want) {
			t.Errorf("SetElsewhere %s = %q, want %q", when, cur.SetElsewhere, want)
		}
	}
	closed("before the first open")
	if err := c.live.Open(); err != nil {
		t.Fatal(err)
	}
	if cur := s.Current(); cur.Document.Arr.URL != "http://stored.local" || cur.Revision != 1 {
		t.Errorf("Current while open = %+v, want the stored document", cur)
	}
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	closed("after Close")
}

func TestTagMovesWithEveryOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	putRow(t, path, `{"schema":1,"revision":9,"sections":{"arr":4,"library":7},"changed":`+changedAt("arr", "library")+`,"marks":{},"components":{},"document":`+defaultDocument+`}`)
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	revs := map[string]uint64{"arr": 4, "library": 7}
	wantTags(t, s, c.live, revs)
	before := s.Current().tags
	if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	wantTags(t, s, c.live, revs)
	swapped := s.Current().tags
	if err := c.live.Close(); err != nil {
		t.Fatal(err)
	}
	again, _ := testConfigAt(t, path)
	s = openStore(t, again)
	wantTags(t, s, again.live, revs)
	restarted := s.Current().tags
	for _, name := range []string{"arr", "library"} {
		if before[name].open == swapped[name].open || swapped[name].open == restarted[name].open || before[name].open == restarted[name].open {
			t.Errorf("%s tags %v, %v, %v; want a new open token at each open", name, before[name], swapped[name], restarted[name])
		}
	}
	if s.Current().Revision != 9 {
		t.Errorf("Revision = %d, want 9", s.Current().Revision)
	}
}

func TestCurrentIsACopy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	putRow(t, path, storedRow(1, `{"arr":{"url":"u","api_key":null,"indexers":[{"id":"a","key":null}]},"library":{"port":1,"ceiling":1}}`, `{"library.port":"host:h1"}`))
	c, _ := testConfigAt(t, path)
	s := openStore(t, c)
	cur := s.Current()
	if len(cur.Document.Arr.Indexers) != 1 || cur.RestartPending == nil {
		t.Fatalf("Current = %+v, want the stored indexer and mark", cur)
	}
	cur.Document.Arr.Indexers[0].ID = "changed"
	cur.RestartPending["library.port"] = "changed"
	again := s.Current()
	if again.Document.Arr.Indexers[0].ID != "a" || again.RestartPending["library.port"] != "host:h1" {
		t.Errorf("Current = %+v after a caller changed an earlier answer, want it unchanged", again)
	}
}

func TestFirstWriteSealsNewSecret(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	c.defaults = func() testDoc {
		d := testDefaults()
		d.Arr.APIKey = NewSecret("default-key")
		return d
	}
	s := openStore(t, c)
	if v, ok := s.Current().Document.Arr.APIKey.Value(); !ok || v.Reveal() != "default-key" {
		t.Errorf("APIKey.Value() = %q, %v; want the default secret", v.Reveal(), ok)
	}
	raw := liveRow(t, c.live)
	if bytes.Contains(raw, []byte("default-key")) || !bytes.Contains(raw, []byte(`"api_key":"a:`)) {
		t.Errorf("row %s, want the default secret sealed under key a and no plaintext", raw)
	}
}

func TestFirstWriteSealFailureCommitsNothing(t *testing.T) {
	migrated := func() (testDoc, bool, error) {
		d := testDefaults()
		d.Arr.APIKey = NewSecret("old-key")
		d.Arr.Indexers = []indexer{{ID: "x", Key: NewSecret("idx-key")}}
		return d, true, nil
	}
	for name, fail := range map[string]error{
		"no_key":      errors.New("fake sealer: no key"),
		"other_error": errors.New("fake sealer: broken"),
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			c, _ := testConfigAt(t, path)
			c.seal = &fakeSealer{key: "a", fail: fail}
			c.migrate = &Migration[testDoc]{From: "v2", RemoveIn: "v4", Read: migrated}
			var logs bytes.Buffer
			c.logger = slog.New(slog.NewTextHandler(&logs, nil))
			s, err := open(c)
			if err != nil {
				t.Fatal(err)
			}
			err = c.live.Open()
			if err == nil {
				t.Fatal("Open wrote a document whose seal failed")
			}
			if class, _ := bolttable.OpenFailure(err); class != "unreadable" || !errors.Is(err, fail) {
				t.Errorf("Open = %v, class %q; want the seal's error, unreadable", err, class)
			}
			line := logs.String()
			if strings.Count(line, "\n") != 1 || !strings.Contains(line, "level=ERROR") || !strings.Contains(line, "arr.api_key") || !strings.Contains(line, "arr.indexers[0].key") {
				t.Errorf("log = %q, want one ERROR line naming both paths", line)
			}
			for _, plain := range []string{"old-key", "idx-key"} {
				if strings.Contains(line, plain) || strings.Contains(err.Error(), plain) {
					t.Errorf("log %q or error %v holds the plaintext %q", line, err, plain)
				}
			}
			if s.state.Load() != nil {
				t.Error("the store kept the document whose seal failed")
			}
			if !reflect.DeepEqual(s.Current().Document, testDefaults()) {
				t.Errorf("Current = %+v, want the defaults", s.Current().Document)
			}
			_ = c.live.Close()
			if _, found, entries := fileState(t, path); found || len(entries) != 0 {
				t.Errorf("row found %v, audit %+v; want nothing written", found, entries)
			}
		})
	}
}
