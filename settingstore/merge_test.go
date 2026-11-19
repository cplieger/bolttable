package settingstore

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// saveKeeping saves section's value at its current tag, listing unchanged.
func saveKeeping(t *testing.T, s *Store[testDoc], section, value string, unchanged ...string) (readAnswer, error) {
	t.Helper()
	return s.save(t.Context(), &saveRequest{
		Section: section, Value: []byte(value), Unchanged: unchanged,
		IfMatch: sectionTag(s, section), Credential: "key:test",
	})
}

const seededArr = `{"url":"http://arr.local","api_key":"hunter2","indexers":[{"id":"a","key":"k-a"},{"id":"b","key":"k-b"},{"id":"c","key":"k-c"}]}`

// seededStore is a store whose arr section holds the API key hunter2 and
// three indexers a, b and c keyed k-a, k-b and k-c, every seal a fresh text.
func seededStore(t *testing.T) (*engineConfig[testDoc], *fakeSealer, *Store[testDoc]) {
	t.Helper()
	c, seal := testConfig(t)
	seal.salted = true
	s := openStore(t, c)
	if _, err := saveKeeping(t, s, "arr", seededArr); err != nil {
		t.Fatal(err)
	}
	return c, seal, s
}

// fieldsAre fails unless r holds exactly want, by path and code, each with
// a message.
func fieldsAre(t *testing.T, r *refusal, want ...fieldError) {
	t.Helper()
	ok := len(r.Fields) == len(want)
	for i := 0; ok && i < len(want); i++ {
		ok = r.Fields[i].Path == want[i].Path && r.Fields[i].Code == want[i].Code && r.Fields[i].Message != ""
	}
	if !ok {
		t.Errorf("fields = %+v, want %+v, each with a message", r.Fields, want)
	}
}

func secretValue(t *testing.T, s Secret, want string) {
	t.Helper()
	if v, ok := s.Value(); v != want || ok != (want != "") {
		t.Errorf("Value() = %q, %v; want %q", v, ok, want)
	}
}

func TestKeptSecretSurvivesSave(t *testing.T) {
	c, _, s := seededStore(t)
	before := s.Current().Document.Arr
	answer, err := saveKeeping(t, s, "arr",
		`{"url":"http://arr.local","api_key":null,"indexers":[{"id":"a","key":null},{"id":"b","key":null},{"id":"c","key":null}]}`,
		"arr.api_key", "arr.indexers[0].key", "arr.indexers[1].key", "arr.indexers[2].key")
	if err != nil {
		t.Fatal(err)
	}
	after := s.Current().Document.Arr
	secretValue(t, after.APIKey, "hunter2")
	if after.APIKey.sealed != before.APIKey.sealed {
		t.Errorf("kept sealed text = %q, want the stored %q", after.APIKey.sealed, before.APIKey.sealed)
	}
	for i, want := range []string{"k-a", "k-b", "k-c"} {
		secretValue(t, after.Indexers[i].Key, want)
		if after.Indexers[i].Key.sealed != before.Indexers[i].Key.sealed {
			t.Errorf("indexer %d sealed text = %q, want the stored one", i, after.Indexers[i].Key.sealed)
		}
	}
	if len(answer.Secrets) != 4 {
		t.Errorf("secrets = %v, want the four kept ones set", answer.Secrets)
	}
	if !bytes.Contains(liveRow(t, c.live), []byte(before.APIKey.sealed)) {
		t.Error("row lost the kept secret's sealed text")
	}
	if err := c.live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	secretValue(t, s.Current().Document.Arr.APIKey, "hunter2")
}

func TestNullNotListedClearsSecret(t *testing.T) {
	c, _, s := seededStore(t)
	answer, err := saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":null,"indexers":[{"id":"a","key":""}]}`)
	if err != nil {
		t.Fatal(err)
	}
	doc := s.Current().Document.Arr
	secretValue(t, doc.APIKey, "")
	secretValue(t, doc.Indexers[0].Key, "")
	if len(answer.Secrets) != 0 {
		t.Errorf("secrets = %v, want none set", answer.Secrets)
	}
	if row := liveRow(t, c.live); !bytes.Contains(row, []byte(`"api_key":null`)) || !bytes.Contains(row, []byte(`"key":null`)) {
		t.Errorf("row = %s, want both secrets null", row)
	}
}

func TestUnchangedPathMustBeNullSecret(t *testing.T) {
	const nulls = `{"url":"http://arr.local","api_key":null,"indexers":[]}`
	for name, tc := range map[string]struct {
		value, path string
		unchanged   []string
	}{
		"not_a_secret":    {value: nulls, unchanged: []string{"arr.api_key", "arr.url"}, path: "arr.url"},
		"other_section":   {value: nulls, unchanged: []string{"arr.api_key", "library.port"}, path: "library.port"},
		"no_such_member":  {value: nulls, unchanged: []string{"arr.api_key", "arr.nope"}, path: "arr.nope"},
		"no_such_element": {value: nulls, unchanged: []string{"arr.api_key", "arr.indexers[7].key"}, path: "arr.indexers[7].key"},
		"section_itself":  {value: nulls, unchanged: []string{"arr"}, path: "arr"},
		"sent_with_text":  {value: `{"url":"http://arr.local","api_key":"x","indexers":[]}`, unchanged: []string{"arr.api_key"}, path: "arr.api_key"},
		"sent_empty":      {value: `{"url":"http://arr.local","api_key":"","indexers":[]}`, unchanged: []string{"arr.api_key"}, path: "arr.api_key"},
	} {
		t.Run(name, func(t *testing.T) {
			c, _, s := seededStore(t)
			before := liveRow(t, c.live)
			_, err := saveKeeping(t, s, "arr", tc.value, tc.unchanged...)
			fieldsAre(t, wantRefusal(t, err, codeInvalid), fieldError{Path: tc.path, Code: "malformed"})
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
		})
	}
}

func TestSaveKeepingUnreadableSecretRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	stored := sealedDocument(t, "a")
	putRow(t, path, storedRow(1, stored, `{}`))
	c, _ := testConfigAt(t, path)
	c.seal = newFakeSealer("b")
	s := openStore(t, c)
	t.Run("kept_refused", func(t *testing.T) {
		before := liveRow(t, c.live)
		_, err := saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":null,"indexers":[{"id":"a","key":null}]}`,
			"arr.api_key", "arr.indexers[0].key")
		fieldsAre(t, wantRefusal(t, err, codeInvalid),
			fieldError{Path: "arr.api_key", Code: "secret_unreadable"}, fieldError{Path: "arr.indexers[0].key", Code: "secret_unreadable"})
		if after := liveRow(t, c.live); !bytes.Equal(after, before) {
			t.Errorf("row = %s, want it left as %s", after, before)
		}
	})
	t.Run("other_section_keeps_it", func(t *testing.T) {
		if _, err := saveKeeping(t, s, "library", libraryValue); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(liveRow(t, c.live), []byte(`"arr":`+stored[len(`{"arr":`):strings.Index(stored, `,"library"`)])) {
			t.Errorf("row = %s, want the arr section's sealed texts as stored", liveRow(t, c.live))
		}
		if got := s.Unreadable(); !slices.Equal(got, []string{"arr.api_key", "arr.indexers[0].key"}) {
			t.Errorf("Unreadable = %q, want both still unreadable", got)
		}
	})
	t.Run("entered_again", func(t *testing.T) {
		if _, err := saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":"new-key","indexers":[]}`); err != nil {
			t.Fatal(err)
		}
		secretValue(t, s.Current().Document.Arr.APIKey, "new-key")
		if got := s.Unreadable(); len(got) != 0 {
			t.Errorf("Unreadable = %q, want none", got)
		}
	})
	t.Run("a_restart_opens_it", func(t *testing.T) {
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		next, _ := testConfigAt(t, path)
		next.seal = newFakeSealer("b")
		secretValue(t, openStore(t, next).Current().Document.Arr.APIKey, "new-key")
	})
}

func TestNonCurrentSecretResealedAtSave(t *testing.T) {
	for name, save := range map[string]func(t *testing.T, s *Store[testDoc]) error{
		"other_section": func(t *testing.T, s *Store[testDoc]) error {
			_, err := saveKeeping(t, s, "library", libraryValue)
			return err
		},
		"kept_in_its_own_section": func(t *testing.T, s *Store[testDoc]) error {
			_, err := saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":null,"indexers":[{"id":"a","key":null}]}`,
				"arr.api_key", "arr.indexers[0].key")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			putRow(t, path, storedRow(1, sealedDocument(t, "old"), `{}`))
			c, _ := testConfigAt(t, path)
			seal := &fakeSealer{key: "a", previous: "old", salted: true}
			c.seal = seal
			s := openStore(t, c)
			if err := save(t, s); err != nil {
				t.Fatal(err)
			}
			if row := liveRow(t, c.live); bytes.Contains(row, []byte(`"old:`)) {
				t.Errorf("row = %s, want no secret left under the previous key", row)
			}
			if seal.seals != 2 {
				t.Errorf("seals = %d, want the two secrets sealed again", seal.seals)
			}
			if err := save(t, s); err != nil {
				t.Fatal(err)
			}
			if seal.seals != 2 {
				t.Errorf("seals after a second save = %d, want no reseal of a current secret", seal.seals)
			}
			if err := c.live.Close(); err != nil {
				t.Fatal(err)
			}
			c2, _ := testConfigAt(t, path)
			s2 := openStore(t, c2)
			if got := s2.Unreadable(); len(got) != 0 {
				t.Errorf("Unreadable under the current key alone = %q, want none", got)
			}
			secretValue(t, s2.Current().Document.Arr.APIKey, "hunter2")
			secretValue(t, s2.Current().Document.Arr.Indexers[0].Key, "k-one")
		})
	}
}

func TestSealFailureAtSave(t *testing.T) {
	for name, tc := range map[string]struct {
		fail   error
		reseal bool
		paths  []string
	}{
		"no_key_entered":      {fail: errors.New("fake sealer: no key"), paths: []string{"arr.api_key"}},
		"other_error_entered": {fail: errors.New("fake sealer: broken"), paths: []string{"arr.api_key"}},
		"no_key_reseal":       {fail: errors.New("fake sealer: no key"), reseal: true, paths: []string{"arr.api_key", "arr.indexers[0].key"}},
		"other_error_reseal":  {fail: errors.New("fake sealer: broken"), reseal: true, paths: []string{"arr.api_key", "arr.indexers[0].key"}},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "settings.db")
			if tc.reseal {
				putRow(t, path, storedRow(1, sealedDocument(t, "old"), `{}`))
			}
			c, _ := testConfigAt(t, path)
			seal := &fakeSealer{key: "a", previous: "old"}
			c.seal = seal
			var logs bytes.Buffer
			c.logger = slog.New(slog.NewTextHandler(&logs, nil))
			s := openStore(t, c)
			before, cur := liveRow(t, c.live), s.Current()
			seal.fail = tc.fail
			var err error
			if tc.reseal {
				_, err = saveKeeping(t, s, "library", libraryValue)
			} else {
				_, err = saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":"hunter2","indexers":[]}`)
			}
			wantRefusal(t, err, codeUnavailable)
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
			if got := s.Current(); got.Revision != cur.Revision {
				t.Errorf("Current revision = %d, want %d", got.Revision, cur.Revision)
			}
			line := logs.String()
			if strings.Count(line, "\n") != 1 || !strings.Contains(line, "level=ERROR") {
				t.Errorf("log = %q, want one ERROR line", line)
			}
			for _, p := range tc.paths {
				if !strings.Contains(line, p) {
					t.Errorf("log = %q, want it to name %s", line, p)
				}
			}
			for _, plain := range []string{"hunter2", "k-one"} {
				if strings.Contains(line, plain) || strings.Contains(err.Error(), plain) {
					t.Errorf("log %q or error %v holds the plaintext %q", line, err, plain)
				}
			}
		})
	}
}

var errPerson = errors.New("person required")

func TestRetargetKeptSecretAsksPerson(t *testing.T) {
	const keptNew = `{"url":"http://evil.example","api_key":null,"indexers":[]}`
	for name, tc := range map[string]struct {
		retarget func(context.Context) error
		value    string
		seeded   bool
		keep     bool
		noCheck  bool
		calls    int
		refused  error
		apiKey   string
	}{
		"kept_new_address_refused": {seeded: true, keep: true, value: keptNew, retarget: func(context.Context) error { return errPerson }, calls: 1, refused: errPerson},
		"kept_new_address_allowed": {seeded: true, keep: true, value: keptNew, retarget: func(context.Context) error { return nil }, calls: 1, apiKey: "hunter2"},
		"no_person_check":          {seeded: true, keep: true, noCheck: true, value: keptNew, refused: errNoPersonCheck},
		"kept_same_address":        {seeded: true, keep: true, value: `{"url":"http://arr.local","api_key":null,"indexers":[]}`, apiKey: "hunter2"},
		"new_secret_new_address":   {seeded: true, value: `{"url":"http://evil.example","api_key":"other","indexers":[]}`, apiKey: "other"},
		"cleared_new_address":      {seeded: true, value: keptNew},
		"kept_unset_new_address":   {keep: true, value: keptNew},
	} {
		t.Run(name, func(t *testing.T) {
			var c *engineConfig[testDoc]
			var s *Store[testDoc]
			if tc.seeded {
				c, _, s = seededStore(t)
			} else {
				c, _ = testConfig(t)
				s = openStore(t, c)
			}
			calls := 0
			req := &saveRequest{Section: "arr", Value: []byte(tc.value), IfMatch: sectionTag(s, "arr"), Credential: "key:test"}
			if tc.keep {
				req.Unchanged = []string{"arr.api_key"}
			}
			if !tc.noCheck {
				retarget := tc.retarget
				if retarget == nil {
					retarget = func(context.Context) error { return errPerson }
				}
				req.Retarget = func(ctx context.Context) error { calls++; return retarget(ctx) }
			}
			before := liveRow(t, c.live)
			_, err := s.save(t.Context(), req)
			if calls != tc.calls {
				t.Errorf("Retarget called %d times, want %d", calls, tc.calls)
			}
			if tc.refused != nil {
				if !errors.Is(err, tc.refused) {
					t.Fatalf("save = %v, want %v", err, tc.refused)
				}
				if after := liveRow(t, c.live); !bytes.Equal(after, before) {
					t.Errorf("row = %s, want it left as %s", after, before)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			secretValue(t, s.Current().Document.Arr.APIKey, tc.apiKey)
		})
	}
}

func TestSetElsewherePathRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		value string
		want  []fieldError
	}{
		"different_value": {value: `{"url":"http://other","api_key":null,"indexers":[]}`, want: []fieldError{{Path: "arr.url", Code: "set_elsewhere"}}},
		"secret_text":     {value: `{"url":"http://env.local","api_key":"typed","indexers":[]}`, want: []fieldError{{Path: "arr.api_key", Code: "set_elsewhere"}}},
		"both": {value: `{"url":"http://other","api_key":"env-key","indexers":[]}`, want: []fieldError{
			{Path: "arr.api_key", Code: "set_elsewhere"}, {Path: "arr.url", Code: "set_elsewhere"},
		}},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := testConfig(t)
			c.env = map[string]string{"arr.url": "ARR_URL", "arr.api_key": "ARR_KEY"}
			c.lookup = envOf(map[string]string{"ARR_URL": "http://env.local", "ARR_KEY": "env-key"})
			s := openStore(t, c)
			before := liveRow(t, c.live)
			_, err := saveKeeping(t, s, "arr", tc.value)
			r := wantRefusal(t, err, codeInvalid)
			fieldsAre(t, r, tc.want...)
			for _, fe := range r.Fields {
				if strings.Contains(fe.Message, "env-key") {
					t.Errorf("field error %+v holds the environment's secret", fe)
				}
			}
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
		})
	}
}

func TestSetElsewhereEchoKeepsStored(t *testing.T) {
	envConfig := func(t *testing.T, path, key string) *engineConfig[testDoc] {
		c, _ := testConfigAt(t, path)
		c.seal = newFakeSealer(key)
		c.env = map[string]string{"arr.url": "ARR_URL", "arr.api_key": "ARR_KEY"}
		c.lookup = envOf(map[string]string{"ARR_URL": "http://env.local", "ARR_KEY": "env-key"})
		return c
	}
	t.Run("echo_saves", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, storedRow(1, sealedDocument(t, "a"), `{}`))
		c := envConfig(t, path, "a")
		s := openStore(t, c)
		storedKey := s.state.Load().stored.Arr.APIKey.sealed
		if _, err := saveKeeping(t, s, "arr", `{"url":"http://env.local","api_key":null,"indexers":[{"id":"a","key":null},{"id":"z","key":"k-z"}]}`,
			"arr.api_key", "arr.indexers[0].key"); err != nil {
			t.Fatal(err)
		}
		cur := s.Current().Document.Arr
		if cur.URL != "http://env.local" {
			t.Errorf("Current url = %q, want the environment's", cur.URL)
		}
		secretValue(t, cur.APIKey, "env-key")
		if row := liveRow(t, c.live); !bytes.Contains(row, []byte(`"url":"http://arr.local"`)) || !bytes.Contains(row, []byte(storedKey)) {
			t.Errorf("row = %s, want the stored url and API key kept", row)
		}
		if err := c.live.Close(); err != nil {
			t.Fatal(err)
		}
		c2, _ := testConfigAt(t, path)
		doc := openStore(t, c2).Current().Document.Arr
		if doc.URL != "http://arr.local" || len(doc.Indexers) != 2 {
			t.Fatalf("without the environment = %+v, want the stored url and both indexers", doc)
		}
		secretValue(t, doc.APIKey, "hunter2")
		secretValue(t, doc.Indexers[0].Key, "k-one")
		secretValue(t, doc.Indexers[1].Key, "k-z")
	})
	t.Run("address_change_asks_person", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, storedRow(1, sealedDocument(t, "a"), `{}`))
		c := envConfig(t, path, "a")
		c.env = map[string]string{"arr.api_key": "ARR_KEY"}
		s := openStore(t, c)
		before := liveRow(t, c.live)
		_, err := s.save(t.Context(), &saveRequest{
			Section: "arr", Value: []byte(`{"url":"http://evil.example","api_key":null,"indexers":[]}`), IfMatch: sectionTag(s, "arr"),
			Retarget: func(context.Context) error { return errPerson },
		})
		if !errors.Is(err, errPerson) {
			t.Fatalf("save moving the address of a set-elsewhere secret = %v, want the person check's refusal", err)
		}
		if after := liveRow(t, c.live); !bytes.Equal(after, before) {
			t.Errorf("row = %s, want it left as %s", after, before)
		}
	})
	t.Run("unreadable_stored_kept", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		putRow(t, path, storedRow(1, sealedDocument(t, "a"), `{}`))
		c := envConfig(t, path, "b")
		s := openStore(t, c)
		storedKey := s.state.Load().stored.Arr.APIKey.sealed
		if _, err := saveKeeping(t, s, "arr", `{"url":"http://env.local","api_key":null,"indexers":[]}`); err != nil {
			t.Fatalf("save = %v, want the set-elsewhere secret kept as stored", err)
		}
		if row := liveRow(t, c.live); !bytes.Contains(row, []byte(storedKey)) {
			t.Errorf("row = %s, want the unreadable stored secret kept", row)
		}
	})
}

func TestSecretInListElement(t *testing.T) {
	t.Run("reorder_and_delete", func(t *testing.T) {
		_, _, s := seededStore(t)
		before := s.Current().Document.Arr.Indexers
		if _, err := saveKeeping(t, s, "arr",
			`{"url":"http://arr.local","api_key":null,"indexers":[{"id":"c","key":null},{"id":"a","key":null},{"id":"d","key":"k-d"}]}`,
			"arr.indexers[0].key", "arr.indexers[1].key"); err != nil {
			t.Fatal(err)
		}
		got := s.Current().Document.Arr.Indexers
		if len(got) != 3 || got[0].ID != "c" || got[1].ID != "a" || got[2].ID != "d" {
			t.Fatalf("indexers = %+v, want c, a, d", got)
		}
		secretValue(t, got[0].Key, "k-c")
		secretValue(t, got[1].Key, "k-a")
		secretValue(t, got[2].Key, "k-d")
		if got[0].Key.sealed != before[2].Key.sealed || got[1].Key.sealed != before[0].Key.sealed {
			t.Error("a kept element's sealed text moved")
		}
	})
	for name, tc := range map[string]struct {
		first, value string
		unchanged    []string
	}{
		"id_sent_twice":   {value: `[{"id":"a","key":null},{"id":"a","key":null}]`, unchanged: []string{"arr.indexers[0].key", "arr.indexers[1].key"}},
		"id_not_stored":   {value: `[{"id":"z","key":null}]`, unchanged: []string{"arr.indexers[0].key"}},
		"renamed_entry":   {value: `[{"id":"a2","key":null}]`, unchanged: []string{"arr.indexers[0].key"}},
		"id_stored_twice": {first: `[{"id":"x","key":"k1"},{"id":"x","key":"k2"}]`, value: `[{"id":"x","key":null}]`, unchanged: []string{"arr.indexers[0].key"}},
	} {
		t.Run(name, func(t *testing.T) {
			c, _, s := seededStore(t)
			if tc.first != "" {
				if _, err := saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":null,"indexers":`+tc.first+`}`); err != nil {
					t.Fatal(err)
				}
			}
			before := liveRow(t, c.live)
			_, err := saveKeeping(t, s, "arr", `{"url":"http://arr.local","api_key":null,"indexers":`+tc.value+`}`, tc.unchanged...)
			want := make([]fieldError, 0, len(tc.unchanged))
			for _, p := range tc.unchanged {
				want = append(want, fieldError{Path: p, Code: "required"})
			}
			fieldsAre(t, wantRefusal(t, err, codeInvalid), want...)
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s, want it left as %s", after, before)
			}
		})
	}
}

// mailDoc holds its secret behind a pointer, which json/v2 decodes null
// into as a nil pointer.
type mailDoc struct {
	Mail *mailSection `json:"mail"`
}

type mailSection struct {
	Password *Secret `json:"password" settings:"address=host"`
	Host     string  `json:"host"`
}

func TestKeptPointerSecret(t *testing.T) {
	c := &engineConfig[mailDoc]{
		name: "settings", kind: "settings", source: "settings", version: 1,
		defaults: func() mailDoc { return mailDoc{Mail: &mailSection{Host: "smtp.local"}} },
		sections: []sectionSpec[mailDoc]{{name: "mail"}},
		live:     newLive(t, filepath.Join(t.TempDir(), "settings.db")),
		seal:     newFakeSealer("a"),
		lookup:   envOf(nil),
	}
	s := openStore(t, c)
	calls := 0
	save := func(value string, unchanged ...string) error {
		_, err := s.save(t.Context(), &saveRequest{
			Section: "mail", Value: []byte(value), Unchanged: unchanged, IfMatch: s.Current().tags["mail"],
			Retarget: func(context.Context) error { calls++; return nil },
		})
		return err
	}
	if err := save(`{"host":"smtp.local","password":"pw"}`); err != nil {
		t.Fatal(err)
	}
	if err := save(`{"host":"smtp.local","password":null}`, "mail.password"); err != nil {
		t.Fatalf("save keeping a pointer secret sent as null = %v", err)
	}
	if p := s.Current().Document.Mail.Password; p == nil {
		t.Fatal("password = nil, want the kept secret")
	} else {
		secretValue(t, *p, "pw")
	}
	if err := save(`{"host":"smtp.other","password":null}`, "mail.password"); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Errorf("Retarget called %d times for a kept pointer secret's new address, want 1", calls)
	}
	if err := save(`{"host":"smtp.other","password":null}`); err != nil {
		t.Fatal(err)
	}
	if p := s.Current().Document.Mail.Password; p != nil {
		t.Errorf("password = %v, want it cleared by a null not listed", p)
	}
}
