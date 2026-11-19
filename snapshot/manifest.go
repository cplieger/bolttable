package snapshot

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"time"
)

// The manifest's entry name, its label under the key file, its format and
// its size bound.
const (
	entryManifest  = "manifest.json"
	manifestLabel  = "bolttable/snapshot/manifest"
	manifestFormat = 1
	maxManifest    = 64 << 10
)

// manifest is an archive's manifest.json.
type manifest struct {
	Created    time.Time            `json:"created"`
	Parts      map[string]partEntry `json:"parts"`
	App        string               `json:"app"`
	AppVersion string               `json:"app_version"`
	KeyID      string               `json:"key_id"`
	MAC        string               `json:"mac"`
	Format     int                  `json:"format"`
}

// partEntry is one part's line in the manifest. Schema is the part's
// schema as written: an integer, or for the accounts part the object
// {"store", "codec"}; version and accounts are its decoded value.
type partEntry struct {
	SHA256   string          `json:"sha256"`
	Schema   json.RawMessage `json:"schema"`
	accounts AccountsSchema
	version  int
}

// newPartEntry is part's line for a file of schema version (acc for the
// accounts part) whose SHA-256 is sum.
func newPartEntry(part string, version int, acc AccountsSchema, sum []byte) partEntry {
	e := partEntry{SHA256: hex.EncodeToString(sum), version: version, accounts: acc}
	if part == partAccounts {
		e.Schema = fmt.Appendf(nil, `{"store":%d,"codec":%d}`, acc.Store, acc.Codec)
	} else {
		e.Schema = strconv.AppendInt(nil, int64(version), 10)
	}
	return e
}

// canonical is the message m's MAC covers (see canonicalBytes).
func (m *manifest) canonical() ([]byte, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return canonicalBytes(raw)
}

// canonicalBytes is the message a manifest's MAC covers: the object raw
// holds without its mac and key_id members, keys sorted by their UTF-8
// bytes at every depth, no insignificant whitespace, encoding/json's
// escaping. json.Marshal of a map[string]any writes exactly that, and
// UseNumber keeps each number's literal, so the bytes depend on the
// members alone, never on how raw orders or spaces them.
func canonicalBytes(raw []byte) ([]byte, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var obj map[string]any
	if err := d.Decode(&obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, errors.New("not an object")
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("bytes after the object")
	}
	delete(obj, "mac")
	delete(obj, "key_id")
	return json.Marshal(obj)
}

// seal writes m's key_id and mac from k's MAC over its canonical bytes.
// A failed MAC writes neither.
func (m *manifest) seal(k keys) error {
	msg, err := m.canonical()
	if err != nil {
		return fmt.Errorf("snapshot: encode the manifest: %w", err)
	}
	id, tag, err := k.MAC(manifestLabel, msg)
	if err != nil {
		return fmt.Errorf("snapshot: MAC the manifest: %w", err)
	}
	m.KeyID, m.MAC = id, hex.EncodeToString(tag)
	return nil
}

// marshal is m as an archive's manifest.json.
func (m *manifest) marshal() ([]byte, error) { return json.Marshal(m) }

// verify decodes an archive's manifest.json and checks its MAC under k,
// answering snapshot_invalid for a manifest that is not exactly the
// format's, and snapshot_key_mismatch when no key k holds verifies it. A
// MAC made under the previous key verifies.
func verify(k keys, raw []byte) (*manifest, error) {
	m, err := parseManifest(raw)
	if err != nil {
		return nil, invalidRefusal(entryManifest, err.Error())
	}
	if err := verifyMAC(k, m, raw); err != nil {
		return nil, err
	}
	return m, nil
}

// verifyMAC checks the MAC of m, parsed from raw, under k.
func verifyMAC(k keys, m *manifest, raw []byte) error {
	msg, err := canonicalBytes(raw)
	if err != nil {
		return invalidRefusal(entryManifest, err.Error())
	}
	tag, err := hex.DecodeString(m.MAC)
	if err != nil {
		return invalidRefusal(entryManifest, "mac: "+err.Error())
	}
	if _, err := k.VerifyMAC(manifestLabel, msg, m.KeyID, tag); err != nil {
		return &refusal{Code: codeKeyMismatch}
	}
	return nil
}

// The manifest as decoded: a nil member was absent or null.
type (
	manifestWire struct {
		Format     *int                 `json:"format"`
		App        *string              `json:"app"`
		AppVersion *string              `json:"app_version"`
		Created    *time.Time           `json:"created"`
		Parts      map[string]*partWire `json:"parts"`
		KeyID      *string              `json:"key_id"`
		MAC        *string              `json:"mac"`
	}
	partWire struct {
		SHA256 *string        `json:"sha256"`
		Schema jsontext.Value `json:"schema"`
	}
	accountsWire struct {
		Store *int `json:"store"`
		Codec *int `json:"codec"`
	}
)

// strict refuses a member the format does not name, a name given twice,
// and invalid UTF-8; member names match exactly.
var strict = jsonv2.RejectUnknownMembers(true)

// parseManifest decodes raw strictly, refusing a missing member and a
// value outside the format.
func parseManifest(raw []byte) (*manifest, error) {
	if len(raw) > maxManifest {
		return nil, fmt.Errorf("over %d bytes", maxManifest)
	}
	var w manifestWire
	if err := jsonv2.Unmarshal(raw, &w, strict); err != nil {
		return nil, errors.New(describeJSON(err, ""))
	}
	for name, present := range map[string]bool{
		"format": w.Format != nil, memberApp: w.App != nil, "app_version": w.AppVersion != nil,
		"created": w.Created != nil, "parts": w.Parts != nil, "key_id": w.KeyID != nil, "mac": w.MAC != nil,
	} {
		if !present {
			return nil, fmt.Errorf("no %s", name)
		}
	}
	switch {
	case *w.Format != manifestFormat:
		return nil, fmt.Errorf("format %d, this library reads %d", *w.Format, manifestFormat)
	case !isCode(*w.App):
		return nil, fmt.Errorf("app %q is not a code", *w.App)
	case len(w.Parts) == 0:
		return nil, errors.New("no parts")
	case *w.KeyID == "":
		return nil, errors.New("empty key_id")
	case *w.MAC == "" || len(*w.MAC)%2 != 0 || !isLowerHex(*w.MAC):
		return nil, errors.New("mac is not lowercase hex")
	}
	m := &manifest{
		Format: *w.Format, App: *w.App, AppVersion: *w.AppVersion, Created: *w.Created,
		KeyID: *w.KeyID, MAC: *w.MAC, Parts: make(map[string]partEntry, len(w.Parts)),
	}
	for name, p := range w.Parts {
		e, err := parsePart(name, p)
		if err != nil {
			return nil, err
		}
		m.Parts[name] = e
	}
	return m, nil
}

// parsePart decodes part name's line: an integer schema, or the accounts
// part's {store, codec}, and a SHA-256 in lowercase hex.
func parsePart(name string, p *partWire) (partEntry, error) {
	at := "/parts/" + name
	if name != partData && name != partSettings && name != partAccounts {
		return partEntry{}, fmt.Errorf("%s: not a part", where(jsontext.Pointer(at)))
	}
	if p == nil || p.SHA256 == nil {
		return partEntry{}, errors.New(at + ": " + "no sha256")
	}
	if len(*p.SHA256) != 2*32 || !isLowerHex(*p.SHA256) {
		return partEntry{}, errors.New(at + ": " + "sha256 is not 64 lowercase hex digits")
	}
	if len(p.Schema) == 0 || string(p.Schema) == "null" {
		return partEntry{}, errors.New(at + ": " + "no schema")
	}
	e := partEntry{Schema: json.RawMessage(bytes.Clone(p.Schema)), SHA256: *p.SHA256}
	if name == partAccounts {
		var a accountsWire
		if err := jsonv2.Unmarshal(p.Schema, &a, strict); err != nil {
			return partEntry{}, errors.New(describeJSON(err, jsontext.Pointer(at+"/schema")))
		}
		if a.Store == nil || a.Codec == nil {
			return partEntry{}, errors.New(at + ": " + "schema needs both store and codec")
		}
		e.accounts = AccountsSchema{Store: *a.Store, Codec: *a.Codec}
		return e, nil
	}
	if err := jsonv2.Unmarshal(p.Schema, &e.version, strict); err != nil {
		return partEntry{}, errors.New(describeJSON(err, jsontext.Pointer(at+"/schema")))
	}
	return e, nil
}

// describeJSON says what a decode error of the value at base refused in
// the format's terms, since its own text names Go types a person who sent
// the archive never sees.
func describeJSON(err error, base jsontext.Pointer) string {
	if sx, ok := errors.AsType[*jsontext.SyntacticError](err); ok {
		return fmt.Sprintf("not JSON at byte %d: %v", sx.ByteOffset, sx.Err)
	}
	se, ok := errors.AsType[*jsonv2.SemanticError](err)
	if !ok {
		return err.Error()
	}
	switch {
	case errors.Is(se.Err, jsonv2.ErrUnknownName):
		return fmt.Sprintf("%s: unknown member %q", where(base+se.JSONPointer.Parent()), se.JSONPointer.LastToken())
	case se.JSONKind == '0' && se.GoType != nil && se.GoType.Kind() == reflect.Int:
		return fmt.Sprintf("%s: %s is not an integer", where(base+se.JSONPointer), se.JSONValue)
	case se.Err != nil:
		return fmt.Sprintf("%s: %v", where(base+se.JSONPointer), se.Err)
	}
	return fmt.Sprintf("%s: %s is not what the format takes there", where(base+se.JSONPointer), kindName(se.JSONKind))
}

// where names the value at p.
func where(p jsontext.Pointer) string {
	if p == "" {
		return "the manifest"
	}
	return string(p)
}

// kindName names a JSON kind.
func kindName(k jsontext.Kind) string {
	switch k {
	case '{':
		return "an object"
	case '[':
		return "an array"
	case '"':
		return "a string"
	case 't', 'f':
		return "a boolean"
	case 'n':
		return "null"
	case '0':
		return "a number"
	}
	return "a value"
}

// isLowerHex reports whether s holds only lowercase hex digits.
func isLowerHex(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
