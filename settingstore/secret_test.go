package settingstore

import (
	"bytes"
	stdjson "encoding/json"
	"encoding/json/v2"
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestSecretsSealUnderStorePurpose(t *testing.T) {
	for _, name := range []string{"settings", "security"} {
		t.Run(name, func(t *testing.T) {
			c, seal := testConfig(t)
			c.name = name
			doc := testDefaults()
			doc.Arr.APIKey = entered("hunter2")
			doc.Arr.Indexers = []indexer{{ID: "a", Key: entered("k-one")}}
			if err := c.sealEntered(&doc); err != nil {
				t.Fatal(err)
			}
			want := "bolttable/settingstore/" + name
			if got := seal.seen(); !slices.Equal(got, []string{want, want}) {
				t.Errorf("sealed under %q, want %q for both paths", got, want)
			}
			if v, ok := doc.Arr.APIKey.Value(); !ok || v != "hunter2" {
				t.Errorf("APIKey.Value() after the seal = %q, %v", v, ok)
			}
			stored, err := json.Marshal(&doc, storedJSON)
			if err != nil {
				t.Fatal(err)
			}
			var back testDoc
			if err := json.Unmarshal(stored, &back, storedJSON); err != nil {
				t.Fatal(err)
			}
			if bad := c.openSealed(&back); len(bad) != 0 {
				t.Errorf("openSealed = %q unreadable, want none", bad)
			}
			if got := seal.seen(); len(got) != 4 || got[2] != want || got[3] != want {
				t.Errorf("opened under %q, want %q for both paths", got, want)
			}
			if v, ok := back.Arr.Indexers[0].Key.Value(); !ok || v != "k-one" {
				t.Errorf("Indexers[0].Key.Value() after the open = %q, %v", v, ok)
			}
		})
	}
}

func TestSecretNeverMarshalsPlaintext(t *testing.T) {
	var arr arrSection
	if err := json.Unmarshal([]byte(`{"url":"http://arr.local","api_key":"hunter2","indexers":[{"id":"a","key":"k-one"}]}`), &arr, bodyJSON); err != nil {
		t.Fatal(err)
	}
	if arr.APIKey.state != secretEntered || arr.APIKey.plain != "hunter2" {
		t.Fatalf("a body string decoded to %+v, want entered plaintext", arr.APIKey)
	}
	doc := testDefaults()
	doc.Arr = arr
	t.Run("stored_unsealed_refused", func(t *testing.T) {
		if b, err := json.Marshal(&doc, storedJSON); !errors.Is(err, errUnsealed) {
			t.Errorf("stored encoding of an unsealed secret = %s, %v; want errUnsealed", b, err)
		}
	})
	c, _ := testConfig(t)
	if err := c.sealEntered(&doc); err != nil {
		t.Fatal(err)
	}
	encodings := map[string]func() ([]byte, error){
		"stored":           func() ([]byte, error) { return json.Marshal(&doc, storedJSON) },
		"wire":             func() ([]byte, error) { return json.Marshal(&doc, wireJSON) },
		"json_v2_default":  func() ([]byte, error) { return json.Marshal(&doc) },
		"encoding_json_v1": func() ([]byte, error) { return stdjson.Marshal(&doc) },
	}
	for name, enc := range encodings {
		t.Run(name, func(t *testing.T) {
			b, err := enc()
			if err != nil {
				t.Fatal(err)
			}
			for _, plain := range []string{"hunter2", "k-one"} {
				if bytes.Contains(b, []byte(plain)) {
					t.Errorf("%s holds the plaintext %q", b, plain)
				}
			}
		})
	}
	t.Run("wire_writes_null", func(t *testing.T) {
		b, err := json.Marshal(&doc.Arr, wireJSON)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), `"api_key":null`) || !strings.Contains(string(b), `"key":null`) {
			t.Errorf("wire = %s, want every secret null", b)
		}
	})
	t.Run("stored_writes_the_sealed_text", func(t *testing.T) {
		b, err := json.Marshal(&doc.Arr, storedJSON)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), `"api_key":"`+doc.Arr.APIKey.sealed+`"`) {
			t.Errorf("stored = %s, want the sealed text %q", b, doc.Arr.APIKey.sealed)
		}
		var unset arrSection
		b, err = json.Marshal(&unset, storedJSON)
		if err != nil || !strings.Contains(string(b), `"api_key":null`) {
			t.Errorf("stored unset = %s, %v; want null", b, err)
		}
	})
	t.Run("body_null_is_no_value", func(t *testing.T) {
		var a arrSection
		if err := json.Unmarshal([]byte(`{"api_key":null}`), &a, bodyJSON); err != nil || a.APIKey.state != secretUnset {
			t.Errorf("body null = %+v, %v; want unset", a.APIKey, err)
		}
	})
	t.Run("body_and_stored_refuse_a_non_string", func(t *testing.T) {
		var a arrSection
		if err := json.Unmarshal([]byte(`{"api_key":7}`), &a, bodyJSON); err == nil {
			t.Error("body accepted a number for a secret")
		}
		if err := json.Unmarshal([]byte(`{"api_key":{}}`), &a, storedJSON); err == nil {
			t.Error("stored accepted an object for a secret")
		}
	})
}
