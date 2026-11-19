package settingstore

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// FuzzSaveBody_sealedOrRefused: a save of any section value either commits,
// every secret in the stored row then a sealed text that opens under the
// store's purpose to the value Current serves, or is refused as
// settings_invalid with the row unchanged.
func FuzzSaveBody_sealedOrRefused(f *testing.F) {
	f.Add(true, []byte(`{"url":"http://arr.local","api_key":"fresh-key","indexers":[{"id":"a","key":"k-new"}]}`), "")
	f.Add(true, []byte(`{"url":"http://arr.local","api_key":null,"indexers":[{"id":"b","key":null},{"id":"a","key":null}]}`), "")
	f.Add(true, []byte(`{"url":"http://arr.local","indexers":[{"id":"b"},{"id":"z","key":null}]}`), "arr.indexers[1].key")
	f.Add(true, []byte(`{"url":"http://other.local","api_key":null,"indexers":[]}`), "arr.api_key")
	f.Add(true, []byte(`{"url":"u","api_key":"x","indexers":[{"id":"a","key":"x"},{"id":"a","key":null}]}`), "arr.api_key,arr.url")
	f.Add(true, []byte(`{"url":"u","api_key":"","indexers":[]}`), "")
	f.Add(true, []byte(`{"url":"u","api_key":"hunter2","indexers":null,"extra":1}`), "")
	f.Add(true, []byte(`{"url":1}`), "arr.url")
	f.Add(false, []byte(`{"port":9000,"ceiling":5}`), "")
	f.Add(false, []byte(`{"port":"9000"}`), "library.port")
	f.Add(false, []byte(`null`), "")
	f.Add(false, []byte(`{"port":1,"port":2}`), "")
	f.Add(true, []byte(`[`), "")
	f.Fuzz(func(t *testing.T, arr bool, value []byte, clear string) {
		c, seal, s := seededStore(t)
		section := map[bool]string{true: "arr", false: "library"}[arr]
		var listed []string
		if clear != "" {
			listed = strings.Split(clear, ",")
		}
		before := liveRow(t, c.live)
		_, err := s.save(t.Context(), &saveRequest{
			Section: section, Value: value, Clear: listed, IfMatch: sectionTag(s, section),
			Credential: "key:test", Retarget: func(context.Context) error { return nil },
		})
		if err != nil {
			if r, ok := errors.AsType[*refusal](err); !ok || r.Code != codeInvalid {
				t.Fatalf("save = %v, want a commit or a refusal %q", err, codeInvalid)
			}
			if after := liveRow(t, c.live); !bytes.Equal(after, before) {
				t.Errorf("row = %s after a refused save, want it left as %s", after, before)
			}
			return
		}
		stored := storedDocument(t, liveRow(t, c.live))
		served := s.Current().Document
		secrets := map[string]Secret{}
		eachSecret(reflect.ValueOf(&served).Elem(), "", func(p string, sec *Secret) { secrets[p] = *sec })
		eachSecret(reflect.ValueOf(&stored).Elem(), "", func(p string, sec *Secret) {
			want, ok := secrets[p]
			if !ok {
				t.Errorf("stored secret at %s is not in the served document", p)
				return
			}
			delete(secrets, p)
			value, set := want.Value()
			plain := value.Reveal()
			if !set {
				if sec.state != secretUnset {
					t.Errorf("stored secret at %s is %q, want null for an unset secret", p, sec.sealed)
				}
				return
			}
			opened, _, err := seal.OpenAtRest("bolttable/settingstore/settings", sec.sealed)
			if err != nil || string(opened) != plain || sec.sealed == plain {
				t.Errorf("stored secret at %s = %q (opens %v), want a sealed text of the served value", p, sec.sealed, err)
			}
		})
		for p := range secrets {
			t.Errorf("served secret at %s has no stored counterpart", p)
		}
	})
}

// storedDocument reads a document row's document as the file holds it,
// every secret its sealed text.
func storedDocument(t *testing.T, raw []byte) testDoc {
	t.Helper()
	r, err := decodeRow(raw)
	if err != nil {
		t.Fatal(err)
	}
	var doc testDoc
	if err := json.Unmarshal(r.Document, &doc, storedJSON); err != nil {
		t.Fatal(err)
	}
	return doc
}
