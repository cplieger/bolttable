package settingstore

import (
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// testDoc is a two-section document: arr holds a secret with its address
// and a list whose elements hold secrets, library a boot-only port and a
// value hosts take.
type testDoc struct {
	Arr     arrSection     `json:"arr"`
	Library librarySection `json:"library"`
}

type arrSection struct {
	URL      string    `json:"url"`
	APIKey   Secret    `json:"api_key" settings:"address=url"`
	Indexers []indexer `json:"indexers"`
}

type indexer struct {
	ID  string `json:"id"`
	Key Secret `json:"key"`
}

type librarySection struct {
	Port    int `json:"port"`
	Ceiling int `json:"ceiling"`
}

func testDefaults() testDoc {
	return testDoc{
		Arr:     arrSection{URL: "http://arr.local", Indexers: []indexer{}},
		Library: librarySection{Port: 8080, Ceiling: 4},
	}
}

func testSections() []sectionSpec[testDoc] {
	return []sectionSpec[testDoc]{
		{name: "arr"},
		{name: "library", bootOnly: []string{"library.port"}, pending: hostPending},
	}
}

// hostH1 is the host that takes the library ceiling.
var hostH1 = Component{Name: "host:h1", Label: "h1", Kind: ComponentHost}

// hostPending maps the library ceiling to the host that takes it.
func hostPending(path string) (Component, bool) {
	return hostH1, path == "library.ceiling"
}

// The components a read describes for the process mark and hostH1.
const (
	processText = `"process":{"label":"Media","kind":"restart"}`
	hostH1Text  = `"host:h1":{"label":"h1","kind":"host"}`
)

// testConfig is a valid config over a settings file in a fresh directory,
// sealing with a fake under key "a".
func testConfig(t *testing.T) (*engineConfig[testDoc], *fakeSealer) {
	t.Helper()
	return testConfigAt(t, filepath.Join(t.TempDir(), "settings.db"))
}

// testConfigAt is testConfig over the settings file at path, its handle
// not yet opened and no variable of the environment set.
func testConfigAt(t *testing.T, path string) (*engineConfig[testDoc], *fakeSealer) {
	t.Helper()
	seal := newFakeSealer("a")
	return &engineConfig[testDoc]{
		app:      "Media",
		name:     "settings",
		kind:     "settings",
		source:   "settings",
		version:  1,
		defaults: testDefaults,
		sections: testSections(),
		live:     newLive(t, path),
		seal:     seal,
		lookup:   envOf(nil),
	}, seal
}

func newLive(t *testing.T, path string) *bolttable.Live {
	t.Helper()
	return newLiveWith(t, path, bolttable.Options{})
}

func newLiveWith(t *testing.T, path string, o bolttable.Options) *bolttable.Live {
	t.Helper()
	live, err := bolttable.NewLive(path, FileSchema(), o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	return live
}

// envOf is an environment holding exactly vars.
func envOf(vars map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := vars[name]
		return v, ok
	}
}

// openStore starts a store over c and opens its handle; the store is
// closed when the test ends.
func openStore[D any](t *testing.T, c *engineConfig[D]) *Store[D] {
	t.Helper()
	s := startStore(t, c)
	if err := c.live.Open(); err != nil {
		t.Fatal(err)
	}
	return s
}

// startStore starts a store over c, leaving its handle as it is, and
// closes it when the test ends.
func startStore[D any](t *testing.T, c *engineConfig[D]) *Store[D] {
	t.Helper()
	s, err := open(c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Errorf("Close = %v", err)
		}
	})
	return s
}

// putRow writes raw as the document row of the settings file at path,
// which no handle holds.
func putRow(t *testing.T, path, raw string) {
	t.Helper()
	db, err := bolttable.Open(path, FileSchema(), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	b := []byte(raw)
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return documentTable.Put(tx, documentKey, &b) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// fileState reads the document row and the audit entries of the settings
// file at path, which no handle holds.
func fileState(t *testing.T, path string) (raw []byte, found bool, entries []Entry) {
	t.Helper()
	db, err := bolttable.OpenReadOnly(path, FileSchema(), bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		var err error
		if raw, found, err = documentTable.Get(r, documentKey); err != nil {
			return err
		}
		return auditTable.Scan(r, bolttable.Range{}, func(_ uint64, e *Entry) (bool, error) {
			entries = append(entries, *e)
			return true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return raw, found, entries
}

// liveRow reads the document row through an open handle.
func liveRow(t *testing.T, live *bolttable.Live) []byte {
	t.Helper()
	var raw []byte
	if err := live.View(t.Context(), func(r *bolttable.ReadTx) error {
		var err error
		raw, _, err = documentTable.Get(r, documentKey)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return raw
}

// storedRow is a document row as a build at schema writes it, every
// section at revision 1 and changed at fixtureTime, the document at 1.
func storedRow(schema int, document, marks string) string {
	return fmt.Sprintf(`{"schema":%d,"revision":1,"sections":{"arr":1,"library":1},"changed":%s,"marks":%s,"components":%s,"document":%s}`,
		schema, changedAt("arr", "library"), marks, componentsOf(marks), document)
}

// fixtureTime is when a fixture row's sections last changed.
const fixtureTime = "2026-11-01T08:00:00Z"

// changedAt is a row's changed member with every section at fixtureTime.
func changedAt(sections ...string) string {
	parts := make([]string, 0, len(sections))
	for _, s := range sections {
		parts = append(parts, `"`+s+`":"`+fixtureTime+`"`)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// componentsOf is a row's components member describing every component
// marks names but "process": hostH1 as hostPending declares it, any other
// as a host labelled by its name.
func componentsOf(marks string) string {
	var m map[string]string
	if err := json.Unmarshal([]byte(marks), &m); err != nil {
		panic(err)
	}
	described := map[string]Component{}
	for _, name := range m {
		switch name {
		case "process":
		case hostH1.Name:
			described[name] = hostH1
		default:
			described[name] = Component{Name: name, Label: name, Kind: ComponentHost}
		}
	}
	text, err := json.Marshal(described, json.Deterministic(true))
	if err != nil {
		panic(err)
	}
	return string(text)
}

// sameRow fails unless got, a stored row, holds want with each section's
// changed time a time: a write sets it to when it committed.
func sameRow(t *testing.T, got []byte, want string) {
	t.Helper()
	var g, w map[string]any
	if err := json.Unmarshal(got, &g); err != nil {
		t.Fatalf("%s: %v", got, err)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("%s: %v", want, err)
	}
	for _, m := range []map[string]any{g, w} {
		changed, _ := m["changed"].(map[string]any)
		for k, v := range changed {
			text, _ := v.(string)
			if _, err := time.Parse(time.RFC3339Nano, text); err != nil {
				t.Errorf("changed %s = %v, want a time", k, v)
			}
			changed[k] = "a time"
		}
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("row = %s, want %s", got, want)
	}
}

// defaultDocument is testDefaults as the stored row holds it.
const defaultDocument = `{"arr":{"url":"http://arr.local","api_key":null,"indexers":[]},"library":{"port":8080,"ceiling":4}}`

var errForeign = errors.New("fake sealer: not sealed under a key it holds")

// fakeSealer seals under one current key and opens under it or a previous
// one, which answers current false; any other key or purpose fails. It
// records every purpose it is asked for.
type fakeSealer struct {
	fail     error
	key      string
	previous string
	purposes []string
	mu       sync.Mutex
	// salted makes every seal of one plaintext a different text, as an
	// AEAD's fresh nonce does.
	salted bool
	seals  int
}

func newFakeSealer(key string) *fakeSealer { return &fakeSealer{key: key} }

func (f *fakeSealer) record(purpose string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purposes = append(f.purposes, purpose)
}

func (f *fakeSealer) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.purposes...)
}

func (f *fakeSealer) SealAtRest(purpose string, payload []byte) (string, error) {
	f.record(purpose)
	if f.fail != nil {
		return "", f.fail
	}
	sealed := f.key + ":" + hex.EncodeToString([]byte(purpose)) + ":" + hex.EncodeToString(payload)
	if f.salted {
		f.mu.Lock()
		f.seals++
		sealed += ":" + strconv.Itoa(f.seals)
		f.mu.Unlock()
	}
	return sealed, nil
}

func (f *fakeSealer) OpenAtRest(purpose, value string) ([]byte, bool, error) {
	f.record(purpose)
	key, rest, ok := strings.Cut(value, ":")
	p, sealed, ok2 := strings.Cut(rest, ":")
	sealed, _, _ = strings.Cut(sealed, ":")
	if !ok || !ok2 || p != hex.EncodeToString([]byte(purpose)) {
		return nil, false, errForeign
	}
	payload, err := hex.DecodeString(sealed)
	if err != nil {
		return nil, false, errForeign
	}
	switch key {
	case f.key:
		return payload, true, nil
	case f.previous:
		if f.previous != "" {
			return payload, false, nil
		}
	}
	return nil, false, errForeign
}

var _ atRest = (*fakeSealer)(nil)
