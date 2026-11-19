package settingstore

import (
	"bytes"
	"maps"
	"path/filepath"
	"strings"
	"testing"
)

func TestEmptyEnvIsSetElsewhere(t *testing.T) {
	path := filepath.Join(t.TempDir(), "settings.db")
	c, _ := testConfigAt(t, path)
	c.env = map[string]string{
		"arr.url":         "ARR_URL",
		"arr.api_key":     "ARR_KEY",
		"library.port":    "LIB_PORT",
		"library.ceiling": "CEILING",
	}
	c.lookup = envOf(map[string]string{"ARR_URL": "", "LIB_PORT": "9090", "ARR_KEY": "from-env"})
	s := openStore(t, c)
	cur := s.Current()
	if want := map[string]string{"arr.api_key": "ARR_KEY", "arr.url": "ARR_URL", "library.port": "LIB_PORT"}; !maps.Equal(cur.SetElsewhere, want) {
		t.Errorf("SetElsewhere = %q, want %q (the empty value listed, the unset CEILING not)", cur.SetElsewhere, want)
	}
	if cur.Document.Arr.URL != "" {
		t.Errorf("arr.url = %q, want the environment's empty value", cur.Document.Arr.URL)
	}
	if cur.Document.Library.Port != 9090 {
		t.Errorf("library.port = %d, want the environment's 9090", cur.Document.Library.Port)
	}
	if v, ok := cur.Document.Arr.APIKey.Value(); !ok || v.Reveal() != "from-env" {
		t.Errorf("api_key = %q, %v; want the environment's value", v.Reveal(), ok)
	}
	raw := liveRow(t, c.live)
	sameRow(t, raw, storedRow(1, defaultDocument, `{}`))
	if bytes.Contains(raw, []byte("from-env")) {
		t.Errorf("row %s holds the environment's secret", raw)
	}
	t.Run("a_whole_section_as_json", func(t *testing.T) {
		c, _ := testConfig(t)
		c.env = map[string]string{"library": "LIBRARY"}
		c.lookup = envOf(map[string]string{"LIBRARY": `{"port":1,"ceiling":2}`})
		cur := openStore(t, c).Current()
		if cur.Document.Library != (librarySection{Port: 1, Ceiling: 2}) || !maps.Equal(cur.SetElsewhere, map[string]string{"library": "LIBRARY"}) {
			t.Errorf("Current = %+v, want library from the environment", cur)
		}
	})
}

func TestEnvValueThatDoesNotDecodeRefused(t *testing.T) {
	c, _ := testConfig(t)
	c.env = map[string]string{"arr.indexers": "INDEXERS", "library": "LIBRARY", "arr.url": "ARR_URL"}
	c.lookup = envOf(map[string]string{
		"INDEXERS": "eighty",
		"LIBRARY":  `{"port":1,"nope":2}`,
		"ARR_URL":  "http://fine.local",
	})
	s, err := open(c)
	if err == nil {
		t.Fatal("open accepted variables that do not decode")
	}
	if s != nil {
		t.Error("open answered a store beside its refusal")
	}
	for _, want := range []string{"INDEXERS", "arr.indexers", "LIBRARY", "library"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("open = %v, want it to name %q", err, want)
		}
	}
	for _, value := range []string{"eighty", "nope", "ARR_URL"} {
		if strings.Contains(err.Error(), value) {
			t.Errorf("open = %v, want no %q in it", err, value)
		}
	}
}
