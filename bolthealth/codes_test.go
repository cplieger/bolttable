package bolthealth

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/go/health/v2"
)

const conditionsGolden = "testdata/conditions.golden.json"

// since is every golden condition's start, in UTC with whole seconds.
var since = time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)

// goldenConditions holds one condition per code with every fact set, then,
// for each code with an optional fact, one with every optional fact absent.
func goldenConditions() []health.Condition {
	full := health.Condition{Code: string(CodeStoreFull), Level: health.LevelProblem, Since: since}
	full.Facts.SetNumber("in_use_bytes", 1073741824)
	full.Facts.SetNumber("max_bytes", 1073741824)

	spaceLow := health.Condition{Code: string(CodeStoreSpaceLow), Level: health.LevelWarning, Since: since}
	spaceLow.Facts.SetNumber("accounts_free_bytes", 52428800)
	spaceLow.Facts.SetNumber("product_free_bytes", 52428800)
	spaceLow.Facts.SetNumber("accounts_need_bytes", 8388608)
	spaceLow.Facts.SetNumber("product_need_bytes", 134217728)
	spaceLow.Facts.SetNumber("export_free_bytes", 104857600)
	spaceLow.Facts.SetNumber("export_need_bytes", 428867584)

	drift := health.Condition{Code: string(CodeStoreDrift), Level: health.LevelProblem, Since: since}
	drift.Facts.SetNumber("accounts_findings_count", 0)
	drift.Facts.SetNumber("product_findings_count", 3)

	failed := health.Condition{Code: string(CodeExportFailed), Level: health.LevelWarning, Since: since}
	failed.Facts.SetText("result", "failed")
	failed.Facts.SetText("class", "export_space")
	failed.Facts.SetInstant("ended_at", since.Add(-time.Minute))
	failed.Facts.SetInstant("last_export_at", since.Add(-25*time.Hour))

	unavailableFolder := health.Condition{Code: string(CodeExportFolderUnavailable), Level: health.LevelWarning, Since: since}
	unavailableFolder.Facts.SetText("class", "export_dir_unmarked")

	exposed := health.Condition{Code: string(CodeExportFolderExposed), ID: "folder_mode", Level: health.LevelWarning, Since: since}
	exposed.Facts.SetText("mode", "0755")

	unavailableStore := health.Condition{Code: string(CodeStoreUnavailable), ID: "product", Level: health.LevelProblem, Since: since}
	unavailableStore.Facts.SetText("class", "unwritable")

	return []health.Condition{
		full,
		spaceLow,
		drift,
		failed,
		unavailableFolder,
		exposed,
		unavailableStore,
		{Code: string(CodeStoreSpaceLow), Level: health.LevelWarning, Since: since},
		{Code: string(CodeStoreDrift), Level: health.LevelProblem, Since: since},
		{Code: string(CodeExportFailed), Level: health.LevelWarning, Since: since},
		{Code: string(CodeExportFolderExposed), ID: "filesystem", Level: health.LevelWarning, Since: since},
		{Code: string(CodeStoreUnavailable), ID: "accounts", Level: health.LevelProblem, Since: since},
	}
}

// conditionsFixture is the golden file's shape, the conditions kit's own:
// the codes, then the conditions built from them.
type conditionsFixture struct {
	Codes      health.Codes       `json:"codes"`
	Conditions []health.Condition `json:"conditions"`
}

func encodeFixture(t *testing.T, f conditionsFixture) []byte {
	t.Helper()
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	return append(b, '\n')
}

func TestConditionCodes(t *testing.T) {
	t.Run("validate", func(t *testing.T) {
		if err := Codes().Validate(); err != nil {
			t.Errorf("Codes().Validate() = %v", err)
		}
	})
	t.Run("names", func(t *testing.T) {
		want := []string{
			"store_full", "store_space_low", "store_drift", "export_failed",
			"export_folder_unavailable", "export_folder_exposed", "store_unavailable",
		}
		constants := []ConditionCode{
			CodeStoreFull, CodeStoreSpaceLow, CodeStoreDrift, CodeExportFailed,
			CodeExportFolderUnavailable, CodeExportFolderExposed, CodeStoreUnavailable,
		}
		got := Codes().Names()
		if !slices.Equal(got, want) {
			t.Errorf("Codes().Names() = %q, want %q", got, want)
		}
		for i, c := range constants {
			if string(c) != want[i] {
				t.Errorf("constant %d = %q, want %q", i, c, want[i])
			}
		}
	})
	t.Run("levels, urgency, subjects and facts", func(t *testing.T) {
		number, text, instant := health.FactNumber, health.FactText, health.FactInstant
		type fact struct {
			name     string
			kind     health.FactKind
			optional bool
			values   []string
		}
		want := []struct {
			level   health.Level
			urgent  bool
			subject string
			facts   []fact
		}{
			{health.LevelProblem, true, "", []fact{{"in_use_bytes", number, false, nil}, {"max_bytes", number, false, nil}}},
			{health.LevelWarning, false, "", []fact{
				{"accounts_free_bytes", number, true, nil},
				{"product_free_bytes", number, true, nil},
				{"accounts_need_bytes", number, true, nil},
				{"product_need_bytes", number, true, nil},
				{"export_free_bytes", number, true, nil},
				{"export_need_bytes", number, true, nil},
			}},
			{health.LevelProblem, false, "", []fact{
				{"accounts_findings_count", number, true, nil}, {"product_findings_count", number, true, nil},
			}},
			{health.LevelWarning, false, "", []fact{
				{"result", text, true, []string{"failed", "skipped"}},
				{"class", text, true, nil},
				{"ended_at", instant, true, nil},
				{"last_export_at", instant, true, nil},
			}},
			{health.LevelWarning, false, "", []fact{
				{"class", text, false, []string{"export_dir_missing", "export_dir_unmarked"}},
			}},
			{health.LevelWarning, false, "check", []fact{{"mode", text, true, nil}}},
			{health.LevelProblem, true, "store", []fact{{"class", text, true, bolttable.Class("").Values()}}},
		}
		codes := Codes()
		if len(codes) != len(want) {
			t.Fatalf("Codes() holds %d codes, want %d", len(codes), len(want))
		}
		for i, w := range want {
			c := codes[i]
			if c.Level != w.level || c.Urgent != w.urgent || c.Subject != w.subject || c.Seen {
				t.Errorf("%s: level %q, urgent %v, subject %q, seen %v; want %q, %v, %q, false",
					c.Name, c.Level, c.Urgent, c.Subject, c.Seen, w.level, w.urgent, w.subject)
			}
			got := make([]fact, 0, len(c.Facts))
			for _, f := range c.Facts {
				got = append(got, fact{f.Name, f.Kind, f.Optional, f.Values})
			}
			if !reflect.DeepEqual(got, w.facts) {
				t.Errorf("%s: facts %+v, want %+v", c.Name, got, w.facts)
			}
		}
	})
	t.Run("store_unavailable class values", func(t *testing.T) {
		got, ok := factValues(Codes(), string(CodeStoreUnavailable), "class")
		if !ok {
			t.Fatal("store_unavailable declares no class fact")
		}
		if want := bolttable.Class("").Values(); !slices.Equal(got, want) {
			t.Errorf("store_unavailable's class Values = %q, want bolttable.Class.Values() %q", got, want)
		}
	})
	t.Run("a new list each call", func(t *testing.T) {
		want := Codes()
		changed := Codes()
		for i := range changed {
			changed[i].Name = "changed"
			for j := range changed[i].Facts {
				changed[i].Facts[j].Name = "changed"
				for k := range changed[i].Facts[j].Values {
					changed[i].Facts[j].Values[k] = "changed"
				}
			}
		}
		if got := Codes(); !reflect.DeepEqual(got, want) {
			t.Errorf("changing an answer's slices changed the next call's:\n%+v\nwant\n%+v", got, want)
		}
	})
	t.Run("golden", testConditionsGolden)
}

// factValues answers the Values of the fact named fact of the code named
// code, and whether the list declares that fact.
func factValues(cs health.Codes, code, fact string) ([]string, bool) {
	for _, c := range cs {
		if c.Name != code {
			continue
		}
		for _, f := range c.Facts {
			if f.Name == fact {
				return f.Values, true
			}
		}
	}
	return nil, false
}

// testConditionsGolden is the conditions kit's golden test over Codes():
// the file holds Codes() and goldenConditions() encoded, its codes equal
// Codes()'s encoding byte for byte, every condition decodes and passes
// Codes().Check, and re-encoding the decoded file gives the same bytes.
func testConditionsGolden(t *testing.T) {
	path := filepath.FromSlash(conditionsGolden)
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, encodeFixture(t, conditionsFixture{Codes(), goldenConditions()}), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v; write it with UPDATE_GOLDEN=1 go test ./bolthealth/ -run TestConditionCodes", err)
	}
	if got := encodeFixture(t, conditionsFixture{Codes(), goldenConditions()}); !bytes.Equal(got, golden) {
		t.Errorf("%s differs from the encoded codes and conditions; regenerate with UPDATE_GOLDEN=1 go test ./bolthealth/ -run TestConditionCodes and review the diff:\n%s", conditionsGolden, got)
	}

	var raw struct {
		Codes json.RawMessage `json:"codes"`
	}
	if err := json.Unmarshal(golden, &raw); err != nil {
		t.Fatalf("decode %s: %v", conditionsGolden, err)
	}
	encoded, err := json.Marshal(Codes())
	if err != nil {
		t.Fatalf("Marshal(Codes()): %v", err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw.Codes); err != nil {
		t.Fatalf("compact the golden codes: %v", err)
	}
	if !bytes.Equal(compact.Bytes(), encoded) {
		t.Errorf("the golden codes differ from Codes()'s encoding:\n%s\nwant\n%s", compact.Bytes(), encoded)
	}

	var decoded conditionsFixture
	if err := json.Unmarshal(golden, &decoded); err != nil {
		t.Fatalf("decode %s: %v", conditionsGolden, err)
	}
	if len(decoded.Conditions) != len(goldenConditions()) {
		t.Errorf("%s holds %d conditions, want %d", conditionsGolden, len(decoded.Conditions), len(goldenConditions()))
	}
	for i, c := range decoded.Conditions {
		if err := Codes().Check(c); err != nil {
			t.Errorf("conditions[%d] (%s): Check() = %v", i, c.Code, err)
		}
	}
	if got := encodeFixture(t, decoded); !bytes.Equal(got, golden) {
		t.Errorf("re-encoding the decoded %s changed its bytes:\n%s", conditionsGolden, got)
	}
}
