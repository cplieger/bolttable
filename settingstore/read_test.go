package settingstore

import (
	"encoding/hex"
	"encoding/json/v2"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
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
		putRow(t, path, `{"schema":1,"revision":7,"sections":{"arr":3,"library":5},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{"library.ceiling":"host:h1"},"components":{`+hostH1Text+`},"document":`+document+`}`)
		c, _ := testConfigAt(t, path)
		c.env = map[string]string{"library.port": "LIB_PORT"}
		c.lookup = envOf(map[string]string{"LIB_PORT": "9191"})
		s := openStore(t, c)
		// The first open drops the process mark; a swap's reopen keeps it.
		putProcessMark(t, c.live)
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
			"set_elsewhere": {"library.port": "LIB_PORT"},
			"restart_pending": {"library.ceiling": "host:h1", "library.port": "process"},
			"components": {`+processText+`, `+hostH1Text+`},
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
			"document": `+defaultDocument+`, "set_elsewhere": {}, "restart_pending": {}, "components": {}, "secrets": {}, "derive_pending": false}`)
	})
}

// putProcessMark writes a "process" mark on library.port into the row live
// holds and reopens it through a swap, which keeps the marks it finds.
func putProcessMark(t *testing.T, live *bolttable.Live) {
	t.Helper()
	r, err := decodeRow(liveRow(t, live))
	if err != nil {
		t.Fatal(err)
	}
	r.Marks["library.port"] = "process"
	raw, err := encodeRow(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := live.Update(t.Context(), func(tx *bolttable.Tx) error { return documentTable.Put(tx, documentKey, &raw) }); err != nil {
		t.Fatal(err)
	}
	if err := live.Swap(t.Context(), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}
