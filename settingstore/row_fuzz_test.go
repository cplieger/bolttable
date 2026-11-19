package settingstore

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"maps"
	"testing"

	"github.com/cplieger/bolttable"
)

// FuzzStoredRow_roundtrip: a row this build reads, written back the way a
// write writes it, reads as the same row, and its row and document write
// the same bytes again. A row it does not read is refused as format.
func FuzzStoredRow_roundtrip(f *testing.F) {
	f.Add([]byte(storedRow(1, defaultDocument, `{}`)))
	f.Add([]byte(storedRow(1, `{"arr":{"url":"u","api_key":"a:00:6869","indexers":[{"id":"x","key":"a:00:01"},{"id":"y","key":null}]},"library":{"port":1,"ceiling":2}}`, `{"library.port":"process","library.ceiling":"host:h1"}`)))
	f.Add([]byte(`{"schema":1,"revision":9,"sections":{"library":7,"arr":4},"changed":{"arr":"2026-11-01T08:00:00Z","library":"2026-11-01T08:00:00Z"},"marks":{},"components":{},"document":` + defaultDocument + `}`))
	f.Add([]byte(` { "document" : {"arr":{"url":"u","api_key":null,"indexers":[]},"library":{"port":1,"ceiling":2}} , "schema":1,"revision":1,"sections":{"arr":1,"library":1},"marks":{}}`))
	f.Add([]byte(storedRow(2, defaultDocument, `{}`)))
	f.Add([]byte(`{"revision":1,"sections":{},"marks":{},"document":{}}`))
	f.Add([]byte(`{"schema":1,"schema":1,"revision":1,"sections":{"arr":1,"library":1},"marks":{},"document":` + defaultDocument + `}`))
	f.Add([]byte(storedRow(1, `{"arr":{"url":"u","API_KEY":null,"indexers":[]},"library":{"port":1,"ceiling":2}}`, `{}`)))
	f.Add([]byte(storedRow(1, `{"arr":{"url":"u","api_key":"","indexers":[]},"library":{"port":1,"ceiling":2}}`, `{}`)))
	f.Add([]byte(`{"schema":1,"revision":1,"sections":{"arr":1,"library":1},"marks":{},"document":{"arr":`))
	f.Add([]byte("{\"schema\":1,\"revision\":1,\"sections\":{},\"marks\":{\"\xff\":\"x\"},\"document\":{}}"))
	s := &Store[testDoc]{c: &engineConfig[testDoc]{sections: testSections()}}
	f.Fuzz(func(t *testing.T, raw []byte) {
		r, err := decodeRow(raw)
		if err != nil {
			if !errors.Is(err, bolttable.ErrFormat) {
				t.Fatalf("decodeRow = %v, want a format refusal", err)
			}
			return
		}
		doc, docErr := s.decodeDocument(r)
		if docErr != nil && !errors.Is(docErr, bolttable.ErrFormat) {
			t.Fatalf("decodeDocument = %v, want a format refusal", docErr)
		}
		written := r.clone()
		if docErr == nil {
			if written.Document, err = json.Marshal(&doc, storedJSON); err != nil {
				t.Fatalf("encode the read document: %v", err)
			}
		}
		enc, err := encodeRow(written)
		if err != nil {
			t.Fatalf("encodeRow of a row it read = %v", err)
		}
		back, err := decodeRow(enc)
		if err != nil {
			t.Fatalf("decodeRow of %s = %v, want the row it wrote", enc, err)
		}
		if *back.Schema != *r.Schema || back.Revision != r.Revision || !maps.Equal(back.Sections, r.Sections) || !maps.Equal(back.Marks, r.Marks) {
			t.Errorf("row read back = %+v, want %+v", back, r)
		}
		if again, err := encodeRow(back); err != nil || !bytes.Equal(again, enc) {
			t.Errorf("written again = %s, %v; want %s", again, err, enc)
		}
		if docErr != nil {
			return
		}
		got, err := s.decodeDocument(back)
		if err != nil {
			t.Fatalf("decodeDocument of the written row = %v", err)
		}
		if again, err := json.Marshal(&got, storedJSON); err != nil || !bytes.Equal(again, written.Document) {
			t.Errorf("document read back writes %s, %v; want %s", again, err, written.Document)
		}
	})
}
