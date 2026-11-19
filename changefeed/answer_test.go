package changefeed

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
)

// The fixture's Rows kinds are runs and messages, both of view type row; its
// Signal kinds are budgets, threads, alerts and settings.

type fixtureRows struct {
	Runs     []row `json:"runs,omitempty"`
	Messages []row `json:"messages,omitempty"`
}

type fixtureRemovals struct {
	Runs     []string `json:"runs,omitempty"`
	Messages []string `json:"messages,omitempty"`
}

type fixtureChanges struct {
	Head
	Upserts fixtureRows     `json:"upserts"`
	Removed fixtureRemovals `json:"removed"`
}

type rowsMissingMessages struct {
	Runs []row `json:"runs,omitempty"`
}

type removalsMissingMessages struct {
	Runs []string `json:"runs,omitempty"`
}

type rowsWithExtra struct {
	Runs     []row `json:"runs,omitempty"`
	Messages []row `json:"messages,omitempty"`
	Bogus    []row `json:"bogus,omitempty"`
}

type rowsWrongElement struct {
	Runs     []string `json:"runs,omitempty"`
	Messages []row    `json:"messages,omitempty"`
}

type rowsWithSignalKind struct {
	Runs     []row `json:"runs,omitempty"`
	Messages []row `json:"messages,omitempty"`
	Budgets  []row `json:"budgets,omitempty"`
}

type rowsWithoutOmitempty struct {
	Runs     []row `json:"runs"`
	Messages []row `json:"messages,omitempty"`
}

type removalsWrongElement struct {
	Runs     []int    `json:"runs,omitempty"`
	Messages []string `json:"messages,omitempty"`
}

func TestAnswerTypeMustMatchRowsKinds(t *testing.T) {
	fx := newFixture(t, fixtureOptions{})
	check := func(t *testing.T, err error, parts ...string) {
		t.Helper()
		if err == nil {
			t.Fatalf("answer type check = nil error, want one naming %q", parts)
		}
		for _, p := range parts {
			if !strings.Contains(err.Error(), p) {
				t.Errorf("answer type check = %q, want it to name %q", err, p)
			}
		}
	}

	t.Run("matching", func(t *testing.T) {
		if _, err := newAnswerShape[fixtureChanges](fx.feed); err != nil {
			t.Errorf("answer type check = %v, want nil", err)
		}
	})
	t.Run("missing upserts field", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts rowsMissingMessages `json:"upserts"`
			Removed fixtureRemovals     `json:"removed"`
		}](fx.feed)
		check(t, err, "upserts", `"messages"`)
	})
	t.Run("extra upserts field", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts rowsWithExtra   `json:"upserts"`
			Removed fixtureRemovals `json:"removed"`
		}](fx.feed)
		check(t, err, "upserts", `"bogus"`, "no Rows or Roots kind")
	})
	t.Run("wrong element type", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts rowsWrongElement `json:"upserts"`
			Removed fixtureRemovals  `json:"removed"`
		}](fx.feed)
		check(t, err, "upserts", "Runs", "[]string")
	})
	t.Run("signal kind given a field", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts rowsWithSignalKind `json:"upserts"`
			Removed fixtureRemovals    `json:"removed"`
		}](fx.feed)
		check(t, err, `"budgets"`, "Signal kind")
	})
	t.Run("field without omitempty", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts rowsWithoutOmitempty `json:"upserts"`
			Removed fixtureRemovals      `json:"removed"`
		}](fx.feed)
		check(t, err, "Runs", "omitempty")
	})
	t.Run("wrong removal element type", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts fixtureRows          `json:"upserts"`
			Removed removalsWrongElement `json:"removed"`
		}](fx.feed)
		check(t, err, "removed", "Runs", "[]int")
	})
	t.Run("kind given two fields", func(t *testing.T) {
		// go vet refuses a repeated json tag in source, so the type is built
		// at run time; encoding/json would drop both fields.
		rows := reflect.StructOf([]reflect.StructField{
			{Name: "Runs", Type: reflect.TypeFor[[]row](), Tag: `json:"runs,omitempty"`},
			{Name: "Again", Type: reflect.TypeFor[[]row](), Tag: `json:"runs,omitempty"`},
			{Name: "Messages", Type: reflect.TypeFor[[]row](), Tag: `json:"messages,omitempty"`},
		})
		answer := reflect.StructOf([]reflect.StructField{
			{Name: "Head", Type: reflect.TypeFor[Head](), Anonymous: true},
			{Name: "Upserts", Type: rows, Tag: `json:"upserts"`},
			{Name: "Removed", Type: reflect.TypeFor[fixtureRemovals](), Tag: `json:"removed"`},
		})
		_, err := fx.feed.answerFields(answer)
		check(t, err, "upserts", `"runs"`, "twice")
	})
	for _, tc := range []struct {
		part  string
		again reflect.StructField
	}{
		{"upserts", reflect.StructField{Name: "Again", Type: reflect.TypeFor[fixtureRows](), Tag: `json:"upserts"`}},
		{"removed", reflect.StructField{Name: "Again", Type: reflect.TypeFor[fixtureRemovals](), Tag: `json:"removed"`}},
	} {
		t.Run(tc.part+" given two fields", func(t *testing.T) {
			// Built at run time for the same reason as the kind case above.
			answer := reflect.StructOf([]reflect.StructField{
				{Name: "Head", Type: reflect.TypeFor[Head](), Anonymous: true},
				{Name: "Upserts", Type: reflect.TypeFor[fixtureRows](), Tag: `json:"upserts"`},
				{Name: "Removed", Type: reflect.TypeFor[fixtureRemovals](), Tag: `json:"removed"`},
				tc.again,
			})
			_, err := fx.feed.answerFields(answer)
			check(t, err, "Again", tc.part, "twice")
		})
	}
	t.Run("no Head", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Upserts fixtureRows     `json:"upserts"`
			Removed fixtureRemovals `json:"removed"`
		}](fx.feed)
		check(t, err, "Head")
	})
	t.Run("Head under a name", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head    `json:"head"`
			Upserts fixtureRows     `json:"upserts"`
			Removed fixtureRemovals `json:"removed"`
		}](fx.feed)
		check(t, err, "Head")
	})
	t.Run("extra answer field", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts fixtureRows     `json:"upserts"`
			Removed fixtureRemovals `json:"removed"`
			Total   int             `json:"total"`
		}](fx.feed)
		check(t, err, "Total")
	})
	t.Run("upserts not a struct", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts *fixtureRows    `json:"upserts"`
			Removed fixtureRemovals `json:"removed"`
		}](fx.feed)
		check(t, err, "upserts", "struct")
	})
	t.Run("no removed", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts fixtureRows `json:"upserts"`
		}](fx.feed)
		check(t, err, "removed")
	})
	t.Run("not a struct", func(t *testing.T) {
		_, err := newAnswerShape[[]row](fx.feed)
		check(t, err, "struct")
	})
	t.Run("every miss named", func(t *testing.T) {
		_, err := newAnswerShape[struct {
			Head
			Upserts rowsWithSignalKind      `json:"upserts"`
			Removed removalsMissingMessages `json:"removed"`
		}](fx.feed)
		check(t, err, `"budgets"`, "removed", `"messages"`)
	})
}

func TestAnswerFilledByKind(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1", "r2") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return del(tx, fx.runs, "r1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.messages, "a/1") })
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.budgets, "b1") })
	shape, err := newAnswerShape[fixtureChanges](fx.feed)
	if err != nil {
		t.Fatal(err)
	}
	epoch := fx.feed.stateOf(t, viewAdmin, "store").epoch
	answer := func(t *testing.T, q *Query) string {
		t.Helper()
		a, err := fx.feed.catchUp(t.Context(), viewAdmin, q.request())
		if err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(shape.fill(&a))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	t.Run("partial", func(t *testing.T) {
		got := answer(t, &Query{Source: "store", Epoch: Epoch(epoch), Since: 0})
		want := `{"source":"store","epoch":"` + epoch + `","signals":["budgets","threads"],"rev":4,"full":false,` +
			`"upserts":{"runs":[{"name":"r2"}],"messages":[{"name":"a/1"}]},"removed":{"runs":["r1"]}}`
		if got != want {
			t.Errorf("answer = %s\nwant     %s", got, want)
		}
	})
	t.Run("asked kinds only", func(t *testing.T) {
		got := answer(t, &Query{Source: "store", Epoch: Epoch(epoch), Since: 1, Kinds: KindList{"runs"}})
		want := `{"source":"store","epoch":"` + epoch + `","rev":4,"full":false,"upserts":{},"removed":{"runs":["r1"]}}`
		if got != want {
			t.Errorf("answer = %s\nwant     %s", got, want)
		}
	})
	t.Run("full", func(t *testing.T) {
		got := answer(t, &Query{Source: "store", Epoch: Epoch(strings.Repeat("0", 32)), Since: 0})
		want := `{"source":"store","epoch":"` + epoch + `","rev":4,"full":true,"upserts":{},"removed":{}}`
		if got != want {
			t.Errorf("answer = %s\nwant     %s", got, want)
		}
	})
}

type noteRows struct {
	Notes []fmt.Stringer `json:"notes,omitempty"`
}

type noteRemovals struct {
	Notes []string `json:"notes,omitempty"`
}

type noteChanges struct {
	Head
	Upserts noteRows     `json:"upserts"`
	Removed noteRemovals `json:"removed"`
}

// A Rows kind whose view type is an interface may project a row to nil.
func TestAnswerFillsNilInterfaceRow(t *testing.T) {
	schema := bolttable.NewSchema("notes")
	notes := declare(t, namespace(t, schema), 0x01, "notes", false)
	feed, err := newTestFeed(engineConfig{sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: []Kind{
		Rows("notes", notes, keyString, func(*bolttable.ReadTx, []byte, *row) (fmt.Stringer, error) { return nil, nil }),
	}})}})
	if err != nil {
		t.Fatal(err)
	}
	shape, err := newAnswerShape[noteChanges](feed)
	if err != nil {
		t.Fatal(err)
	}
	got := shape.fill(&catchUpAnswer{source: "store", upserts: map[string][]any{"notes": {nil}}})
	if len(got.Upserts.Notes) != 1 || got.Upserts.Notes[0] != nil {
		t.Errorf("notes = %v, want one nil row", got.Upserts.Notes)
	}
}
