package settingstore

import (
	"bytes"
	stdjson "encoding/json"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/go/masked/maskedtest"
)

func TestSecretsSealUnderStorePurpose(t *testing.T) {
	for _, name := range []string{"settings", "security"} {
		t.Run(name, func(t *testing.T) {
			c, seal := testConfig(t)
			c.name = name
			doc := testDefaults()
			doc.Arr.APIKey = NewSecret("hunter2")
			doc.Arr.Indexers = []indexer{{ID: "a", Key: NewSecret("k-one")}}
			if _, err := c.sealSecrets(&doc); err != nil {
				t.Fatal(err)
			}
			want := "bolttable/settingstore/" + name
			if got := seal.seen(); !slices.Equal(got, []string{want, want}) {
				t.Errorf("sealed under %q, want %q for both paths", got, want)
			}
			if v, ok := doc.Arr.APIKey.Value(); !ok || v.Reveal() != "hunter2" {
				t.Errorf("APIKey.Value() after the seal = %q, %v", v.Reveal(), ok)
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
			if v, ok := back.Arr.Indexers[0].Key.Value(); !ok || v.Reveal() != "k-one" {
				t.Errorf("Indexers[0].Key.Value() after the open = %q, %v", v.Reveal(), ok)
			}
		})
	}
}

func TestSecretNeverMarshalsPlaintext(t *testing.T) {
	var arr arrSection
	if err := json.Unmarshal([]byte(`{"url":"http://arr.local","api_key":"hunter2","indexers":[{"id":"a","key":"k-one"}]}`), &arr, bodyJSON); err != nil {
		t.Fatal(err)
	}
	if v, ok := arr.APIKey.Value(); arr.APIKey.state != secretEntered || !ok || v.Reveal() != "hunter2" {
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
	if _, err := c.sealSecrets(&doc); err != nil {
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

// printed renders v through every printer a log line, an error or a test
// failure reaches.
func printed(t *testing.T, v any) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d"} {
		out[verb] = fmt.Sprintf(verb, v)
	}
	if b, err := stdjson.Marshal(v); err == nil {
		out["encoding/json"] = string(b)
	} else {
		t.Errorf("encoding/json: %v", err)
	}
	if b, err := json.Marshal(v); err == nil {
		out["json/v2"] = string(b)
	} else {
		t.Errorf("json/v2: %v", err)
	}
	var text, js bytes.Buffer
	slog.New(slog.NewTextHandler(&text, nil)).Info("m", "v", v)
	slog.New(slog.NewJSONHandler(&js, nil)).Info("m", "v", v)
	out["slog_text"], out["slog_json"] = text.String(), js.String()
	return out
}

func TestSecretNeverPrintsPlaintext(t *testing.T) {
	c, _ := testConfig(t)
	sealed := testDefaults()
	sealed.Arr.APIKey = NewSecret("hunter2")
	if _, err := c.sealSecrets(&sealed); err != nil {
		t.Fatal(err)
	}
	var body arrSection
	if err := json.Unmarshal([]byte(`{"api_key":"hunter2"}`), &body, bodyJSON); err != nil {
		t.Fatal(err)
	}
	for name, s := range map[string]Secret{
		"new_secret": NewSecret("hunter2"),
		"sealed":     sealed.Arr.APIKey,
		"save_body":  body.APIKey,
	} {
		t.Run(name, func(t *testing.T) {
			if v, ok := s.Value(); !ok || v.Reveal() != "hunter2" {
				t.Fatalf("Value() = %q, %v; want the plaintext", v, ok)
			}
			if s.String() != "[redacted]" || s.GoString() != "[redacted]" || s.LogValue().String() != "[redacted]" {
				t.Errorf("String, GoString, LogValue = %q, %q, %q; want [redacted]", s.String(), s.GoString(), s.LogValue().String())
			}
			doc := testDefaults()
			doc.Arr.APIKey = s
			for _, v := range []any{s, &s, doc, &doc} {
				for how, got := range printed(t, v) {
					if maskedtest.Leak(got, "hunter2") {
						t.Errorf("%s of %T = %s, holding the plaintext", how, v, got)
					}
				}
			}
		})
	}
	t.Run("unset", func(t *testing.T) {
		var s Secret
		if s.String() != "" || fmt.Sprintf("%v", s) != "" {
			t.Errorf("an unset secret prints %q, %q; want nothing", s.String(), fmt.Sprintf("%v", s))
		}
		if NewSecret("").state != secretUnset {
			t.Error(`NewSecret("") is not an unset secret`)
		}
	})
}

func TestSecretFieldsMasked(t *testing.T) {
	allow := maskedtest.Allow{Fields: []maskedtest.Field{{In: reflect.TypeFor[Secret](), Name: "sealed"}}}
	if found := maskedtest.Unmasked(allow, reflect.TypeFor[Secret]()); len(found) != 0 {
		t.Errorf("Secret holds text in clear: %q", found)
	}
}
