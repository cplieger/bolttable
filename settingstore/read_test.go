package settingstore

import (
	"encoding/hex"
	"encoding/json/v2"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadShape(t *testing.T) {
	t.Run("every_member", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "settings.db")
		purpose := "bolttable/settingstore/settings"
		apiKey, err := newFakeSealer("a").SealAtRest(purpose, []byte("hunter2"))
		if err != nil {
			t.Fatal(err)
		}
		foreign, err := newFakeSealer("c").SealAtRest(purpose, []byte("k-one"))
		if err != nil {
			t.Fatal(err)
		}
		document := `{"arr":{"url":"http://arr.local","api_key":"` + apiKey + `","indexers":[{"id":"a","key":"` + foreign + `"},{"id":"b","key":null}]},"library":{"port":8080,"ceiling":4}}`
		putRow(t, path, `{"schema":1,"revision":7,"sections":{"arr":3,"library":5},"marks":{"library.ceiling":"host:h1"},"document":`+document+`}`)
		c, _ := testConfigAt(t, path)
		c.env = map[string]string{"library.port": "LIB_PORT"}
		c.lookup = envOf(map[string]string{"LIB_PORT": "9191"})
		s := openStore(t, c)
		answer, err := s.read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(&answer)
		if err != nil {
			t.Fatal(err)
		}
		token := hex.EncodeToString(func() []byte { o := openToken(c.live.Epoch()); return o[:] }())
		sameJSON(t, got, `{
			"revision": 7,
			"revisions": {"arr": "`+token+`.3", "library": "`+token+`.5"},
			"document": {"arr": {"url": "http://arr.local", "api_key": null, "indexers": [{"id": "a", "key": null}, {"id": "b", "key": null}]},
				"library": {"port": 9191, "ceiling": 4}},
			"set_elsewhere": ["library.port"],
			"restart_pending": {"library.ceiling": "host:h1"},
			"secrets": {"arr.api_key": "set", "arr.indexers[0].key": "unreadable"},
			"derive_pending": false
		}`)
		for _, plain := range []string{"hunter2", "k-one", apiKey, foreign} {
			if strings.Contains(string(got), plain) {
				t.Errorf("read %s holds %q", got, plain)
			}
		}
	})
	t.Run("empty_members", func(t *testing.T) {
		c, _ := testConfig(t)
		s := openStore(t, c)
		answer, err := s.read(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(&answer)
		if err != nil {
			t.Fatal(err)
		}
		token := hex.EncodeToString(func() []byte { o := openToken(c.live.Epoch()); return o[:] }())
		sameJSON(t, got, `{"revision": 1, "revisions": {"arr": "`+token+`.1", "library": "`+token+`.1"},
			"document": `+defaultDocument+`, "set_elsewhere": [], "restart_pending": {}, "secrets": {}, "derive_pending": false}`)
	})
}
