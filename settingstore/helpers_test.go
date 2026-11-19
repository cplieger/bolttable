package settingstore

import (
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"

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
		{name: "library", bootOnly: []string{"library.port"}},
	}
}

// testConfig is a valid config over a settings file in a fresh directory,
// sealing with a fake under key "a".
func testConfig(t *testing.T) (*engineConfig[testDoc], *fakeSealer) {
	t.Helper()
	live, err := bolttable.NewLive(filepath.Join(t.TempDir(), "settings.db"), FileSchema(), bolttable.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	seal := newFakeSealer("a")
	return &engineConfig[testDoc]{
		name:     "settings",
		kind:     "settings",
		source:   "settings",
		version:  1,
		defaults: testDefaults,
		sections: testSections(),
		live:     live,
		seal:     seal,
	}, seal
}

// entered is a secret as a save body carries new plaintext.
func entered(plain string) Secret { return Secret{plain: plain, state: secretEntered} }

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
	return f.key + ":" + hex.EncodeToString([]byte(purpose)) + ":" + hex.EncodeToString(payload), nil
}

func (f *fakeSealer) OpenAtRest(purpose, value string) ([]byte, bool, error) {
	f.record(purpose)
	key, rest, ok := strings.Cut(value, ":")
	p, sealed, ok2 := strings.Cut(rest, ":")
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
