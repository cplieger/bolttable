package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The fixture's key ids and MACs, computed outside Go: HMAC-SHA256 under
// SHA-256("test-key current") (and "previous") of the label, a zero byte
// and testdata/manifest-fixture.canonical.
const (
	fixtureKeyID     = "60cc57fec2af42028aa3447fcb594507"                                 // gitleaks:allow
	fixtureMAC       = "57e096f2404bc00f1f0e454c0ad1479bb47aba4fa64b26e3684599e8179ed1ae" // gitleaks:allow
	fixturePrevKeyID = "9fe583d0215ac7336cd459b9a4abdc07"                                 // gitleaks:allow
	fixturePrevMAC   = "c17c7331741de22eba3858a25f08ca828290f6a2a58ad6630b1b99c4cdf245ba" // gitleaks:allow
)

// verify reads a manifest.json as readArchive does: parseManifest, whose
// refusal is snapshot_invalid, then verifyMAC.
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

func readTestdata(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// editFixture is the fixture manifest with edit applied to its members.
func editFixture(t *testing.T, edit func(m map[string]any)) []byte {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(readTestdata(t, "manifest-fixture.json")))
	d.UseNumber()
	var m map[string]any
	if err := d.Decode(&m); err != nil {
		t.Fatal(err)
	}
	edit(m)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// part is the fixture member m.parts[name].
func part(m map[string]any, name string) map[string]any {
	return m["parts"].(map[string]any)[name].(map[string]any)
}

// refusalCode is err's code, or "" when err is no refusal.
func refusalCode(err error) string {
	if r, ok := errors.AsType[*refusal](err); ok {
		return r.Code
	}
	return ""
}

func TestManifestCanonicalBytes(t *testing.T) {
	raw := readTestdata(t, "manifest-fixture.json")
	want := readTestdata(t, "manifest-fixture.canonical")
	for _, member := range []string{`"mac"`, `"key_id"`} {
		if bytes.Contains(want, []byte(member)) {
			t.Fatalf("the committed canonical bytes hold %s", member)
		}
	}
	got, err := canonicalBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("canonicalBytes of the fixture =\n%s\nwant\n%s", got, want)
	}
	m, err := verify(fakeKeys{}, raw)
	if err != nil {
		t.Fatalf("verify of the fixture = %v", err)
	}
	got, err = m.canonical()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("canonical of the decoded fixture =\n%s\nwant\n%s", got, want)
	}
	m.KeyID, m.MAC = "", ""
	if err := m.seal(fakeKeys{}); err != nil {
		t.Fatal(err)
	}
	if m.KeyID != fixtureKeyID || m.MAC != fixtureMAC {
		t.Errorf("seal wrote key_id %q mac %q, want %q %q", m.KeyID, m.MAC, fixtureKeyID, fixtureMAC)
	}
}

func TestManifestSealRoundTrip(t *testing.T) {
	sum := func(s string) []byte { h := sha256.Sum256([]byte(s)); return h[:] }
	m := &manifest{
		Format:     manifestFormat,
		App:        "media_app",
		AppVersion: "3.2.0",
		Created:    time.Date(2026, 11, 19, 21, 4, 5, 0, time.UTC),
		Parts: map[string]partEntry{
			partData:     newPartEntry(partData, 12, AccountsSchema{}, sum("data")),
			partSettings: newPartEntry(partSettings, 4, AccountsSchema{}, sum("settings")),
			partAccounts: newPartEntry(partAccounts, 0, AccountsSchema{Store: 3, Codec: 1}, sum("accounts")),
		},
	}
	if err := m.seal(fakeKeys{}); err != nil {
		t.Fatal(err)
	}
	raw, err := m.marshal()
	if err != nil {
		t.Fatal(err)
	}
	got, err := verify(fakeKeys{}, raw)
	if err != nil {
		t.Fatalf("verify of a sealed manifest = %v\n%s", err, raw)
	}
	if got.App != "media_app" || got.AppVersion != "3.2.0" || !got.Created.Equal(m.Created) || got.Format != 1 {
		t.Errorf("verify answered app %q version %q created %v format %d", got.App, got.AppVersion, got.Created, got.Format)
	}
	if v := got.Parts[partData].version; v != 12 {
		t.Errorf("data schema = %d, want 12", v)
	}
	if v := got.Parts[partSettings].version; v != 4 {
		t.Errorf("settings schema = %d, want 4", v)
	}
	if a := got.Parts[partAccounts].accounts; a != (AccountsSchema{Store: 3, Codec: 1}) {
		t.Errorf("accounts schema = %+v, want store 3 codec 1", a)
	}
	if h := got.Parts[partData].SHA256; h != "3a6eb0790f39ac87c94f3856b2dd2c5d110e6811602261a9a923d3bb23adc8b7" { // gitleaks:allow
		t.Errorf("data sha256 = %q, want SHA-256 of \"data\" in lowercase hex", h)
	}
}

func TestManifestCanonicalKeepsNumberLiterals(t *testing.T) {
	// 2^53+1 has no float64; the canonical bytes keep the literal a
	// second process MACs.
	raw := editFixture(t, func(m map[string]any) { part(m, partData)["schema"] = json.Number("9007199254740993") })
	got, err := canonicalBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	if want := `"data":{"schema":9007199254740993,`; !bytes.Contains(got, []byte(want)) {
		t.Errorf("canonicalBytes = %s, want it to hold %s", got, want)
	}
}

func TestManifestSealWithoutKeyFails(t *testing.T) {
	var m manifest
	if err := json.Unmarshal(readTestdata(t, "manifest-fixture.json"), &m); err != nil {
		t.Fatal(err)
	}
	m.KeyID, m.MAC = "", ""
	if err := m.seal(fakeKeys{keyless: true}); !errors.Is(err, errNoKey) {
		t.Errorf("seal under no key = %v, want the keys' errNoKey", err)
	}
	if m.KeyID != "" || m.MAC != "" {
		t.Errorf("a failed seal wrote key_id %q mac %q", m.KeyID, m.MAC)
	}
}

func TestManifestReorderedStillVerifies(t *testing.T) {
	// The fixture's members in another order, at every depth, and another
	// layout.
	raw := `{"mac":"` + fixtureMAC + `", "key_id":"` + fixtureKeyID + `",
	"parts":{"accounts":{"sha256":"383ec1ea04363be98e45278e161a9eaa60e2d39130eb9a8f643ffc6de8b88696","schema":{"codec":1,"store":3}},
	"data":{"sha256":"ef046b13247a274df794b0c13db901ba4663bb9319a9af46aac283bdf45f6719","schema":12},
	"settings":{"sha256":"d98e071c49ad568332492a67c7e5fb1acb9edbc6db8a8cfe7da8f22e38ed9cd7","schema":4}},
		"created":"2026-11-19T21:04:05Z","app_version":"3.2.0+\u003cbuild>&1","app":"media_app","format":1}`
	if _, err := verify(fakeKeys{}, []byte(raw)); err != nil {
		t.Errorf("verify of the reordered fixture = %v", err)
	}
}

func TestManifestMACMismatch(t *testing.T) {
	for name, edit := range map[string]func(m map[string]any){
		"member_changed": func(m map[string]any) { m["app_version"] = "3.2.1" },
		"part_hash_changed": func(m map[string]any) {
			part(m, partData)["sha256"] = strings.Repeat("0", 64)
		},
		"tag_changed":   func(m map[string]any) { m["mac"] = fixtureMAC[:63] + "f" },
		"tag_31_bytes":  func(m map[string]any) { m["mac"] = fixtureMAC[:62] },
		"other_key_tag": func(m map[string]any) { m["key_id"] = fixturePrevKeyID },
	} {
		t.Run(name, func(t *testing.T) {
			_, err := verify(fakeKeys{}, editFixture(t, edit))
			if code := refusalCode(err); code != codeKeyMismatch {
				t.Errorf("verify = %v, want %s", err, codeKeyMismatch)
			}
		})
	}
}

func TestManifestOtherKey(t *testing.T) {
	t.Run("unknown_key_id", func(t *testing.T) {
		raw := editFixture(t, func(m map[string]any) { m["key_id"] = strings.Repeat("0", 32) })
		if _, err := verify(fakeKeys{}, raw); refusalCode(err) != codeKeyMismatch {
			t.Errorf("verify = %v, want %s", err, codeKeyMismatch)
		}
	})
	t.Run("no_key_held", func(t *testing.T) {
		raw := readTestdata(t, "manifest-fixture.json")
		if _, err := verify(fakeKeys{keyless: true}, raw); refusalCode(err) != codeKeyMismatch {
			t.Errorf("verify = %v, want %s", err, codeKeyMismatch)
		}
	})
}

func TestManifestPreviousKeyAdmits(t *testing.T) {
	m, err := verify(fakeKeys{}, readTestdata(t, "manifest-fixture.json"))
	if err != nil {
		t.Fatal(err)
	}
	m.KeyID, m.MAC = "", ""
	if err := m.seal(fakeKeys{previous: true}); err != nil {
		t.Fatal(err)
	}
	if m.KeyID != fixturePrevKeyID || m.MAC != fixturePrevMAC {
		t.Fatalf("seal under the previous key wrote %q %q, want %q %q", m.KeyID, m.MAC, fixturePrevKeyID, fixturePrevMAC)
	}
	raw, err := m.marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verify(fakeKeys{}, raw); err != nil {
		t.Errorf("verify of a manifest MACed under the previous key = %v, want admitted", err)
	}
}

func TestManifestUnknownMemberInvalid(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(m map[string]any)
		// named is what the refusal's message names.
		named string
	}{
		"top_level":      {func(m map[string]any) { m["comment"] = "x" }, `"comment"`},
		"case_differs":   {func(m map[string]any) { m["App"] = m["app"]; delete(m, "app") }, `"App"`},
		"part_entry":     {func(m map[string]any) { part(m, partData)["size"] = 1 }, `/parts/data: unknown member "size"`},
		"accounts_pair":  {func(m map[string]any) { part(m, partAccounts)["schema"].(map[string]any)["version"] = 1 }, `/parts/accounts/schema: unknown member "version"`},
		"part_name":      {func(m map[string]any) { m["parts"].(map[string]any)["logs"] = part(m, partData) }, "/parts/logs"},
		"empty_part_key": {func(m map[string]any) { m["parts"].(map[string]any)[""] = part(m, partData) }, "/parts/:"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := verify(fakeKeys{}, editFixture(t, tc.edit))
			r, ok := errors.AsType[*refusal](err)
			if !ok || r.Code != codeInvalid {
				t.Fatalf("verify = %v, want %s", err, codeInvalid)
			}
			if len(r.Fields) != 1 || r.Fields[0].Path != entryManifest || !strings.Contains(r.Fields[0].Message, tc.named) {
				t.Errorf("fields = %+v, want one at %s naming %s", r.Fields, entryManifest, tc.named)
			}
		})
	}
}

func TestManifestMalformedInvalid(t *testing.T) {
	fixture := string(readTestdata(t, "manifest-fixture.json"))
	raws := map[string]string{
		"not_json":         "manifest",
		"array":            "[]",
		"trailing_value":   fixture + "{}",
		"duplicate_member": strings.Replace(fixture, `"format": 1,`, `"format": 1, "app": "other_app",`, 1),
		"invalid_utf8":     strings.Replace(fixture, `"media_app"`, "\"media\xffapp\"", 1),
		"over_64_kib":      strings.Replace(fixture, "{", "{"+strings.Repeat(" ", maxManifest), 1),
	}
	edits := map[string]func(m map[string]any){
		"format_2":               func(m map[string]any) { m["format"] = 2 },
		"app_null":               func(m map[string]any) { m["app"] = nil },
		"app_not_a_code":         func(m map[string]any) { m["app"] = "Media App" },
		"no_parts":               func(m map[string]any) { m["parts"] = map[string]any{} },
		"created_not_a_time":     func(m map[string]any) { m["created"] = "yesterday" },
		"data_schema_string":     func(m map[string]any) { part(m, partData)["schema"] = "12" },
		"data_schema_fraction":   func(m map[string]any) { part(m, partData)["schema"] = 12.5 },
		"settings_schema_pair":   func(m map[string]any) { part(m, partSettings)["schema"] = map[string]any{"store": 1, "codec": 1} },
		"accounts_schema_number": func(m map[string]any) { part(m, partAccounts)["schema"] = 3 },
		"sha256_uppercase":       func(m map[string]any) { part(m, partData)["sha256"] = strings.Repeat("A", 64) },
		"sha256_short":           func(m map[string]any) { part(m, partData)["sha256"] = strings.Repeat("a", 62) },
		"mac_not_hex":            func(m map[string]any) { m["mac"] = "zz" + fixtureMAC[2:] },
		"mac_uppercase":          func(m map[string]any) { m["mac"] = strings.ToUpper(fixtureMAC) },
		"key_id_empty":           func(m map[string]any) { m["key_id"] = "" },
	}
	for _, member := range []string{"format", "app", "app_version", "created", "parts", "key_id", "mac"} {
		edits["missing_"+member] = func(m map[string]any) { delete(m, member) }
	}
	for _, member := range []string{"schema", "sha256"} {
		edits["part_missing_"+member] = func(m map[string]any) { delete(part(m, partData), member) }
	}
	for _, member := range []string{"store", "codec"} {
		edits["accounts_missing_"+member] = func(m map[string]any) { delete(part(m, partAccounts)["schema"].(map[string]any), member) }
	}
	for name, edit := range edits {
		raws[name] = string(editFixture(t, edit))
	}
	for name, raw := range raws {
		t.Run(name, func(t *testing.T) {
			_, err := verify(fakeKeys{}, []byte(raw))
			if code := refusalCode(err); code != codeInvalid {
				t.Errorf("verify = %v, want %s", err, codeInvalid)
			}
		})
	}
}
