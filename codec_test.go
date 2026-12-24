package bolttable_test

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
)

// appKey is an app key codec whose format and revision a case picks.
type appKey struct{ format, revision string }

func (c appKey) Format() string                      { return c.format }
func (c appKey) Revision() string                    { return c.revision }
func (appKey) AppendKey(dst []byte, k uint64) []byte { return binary.BigEndian.AppendUint64(dst, k) }
func (appKey) ParseKey(b []byte) (uint64, error)     { return binary.BigEndian.Uint64(b), nil }

// appValue is an app value codec whose format and revision a case picks.
type appValue struct{ format, revision string }

func (c appValue) Format() string                          { return c.format }
func (c appValue) Revision() string                        { return c.revision }
func (appValue) Append(dst []byte, v *row) ([]byte, error) { return json.Marshal(v) }
func (appValue) Decode(b []byte, v *row) error             { return json.Unmarshal(b, v) }
func (appValue) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.row"))
}

func uint64Ordered(o bolttable.OrderedKeyOptions) bolttable.KeyCodec[uint64] {
	return bolttable.OrderedKey(o, ordkey.AppendUint64, func(r *ordkey.Reader) (uint64, error) { return r.ReadUint64() })
}

// codecNamespace is a fresh namespace for one DefineTable case.
func codecNamespace(t *testing.T) *bolttable.Namespace {
	t.Helper()
	return mustNamespace(t, mustSchema(t, "app"), "work", bolttable.NamespaceOptions{ID: "app.work"})
}

func defineKey(t *testing.T, k bolttable.KeyCodec[uint64]) error {
	t.Helper()
	_, err := bolttable.DefineTable(codecNamespace(t), 1, "tasks", k, rowCodec(), bolttable.TableOptions{ID: "app.tasks"})
	return err
}

func defineValue(t *testing.T, v bolttable.Codec[row]) error {
	t.Helper()
	_, err := bolttable.DefineTable(codecNamespace(t), 1, "tasks", bolttable.Uint64Key{}, v, bolttable.TableOptions{ID: "app.tasks"})
	return err
}

var (
	badFormats   = []string{"", "Upper", strings.Repeat("a", 129), "a b", "a+b", "bolttable.x", "bolttable."}
	badRevisions = []string{"a+b", "a b", "é", strings.Repeat("r", 65), "a/b"}
	goodRevision = strings.Repeat("Az09._-", 10)[:64]
	// pasteRevision finds the fresh revision a refusal carries.
	pasteRevision = regexp.MustCompile(`Revision: "([A-Za-z0-9._-]{1,64})"`)
)

func TestDeclarationRefusesBadFormatsAndRevisions(t *testing.T) {
	for _, f := range badFormats {
		wantMisuse(t, "app key format "+f, defineKey(t, appKey{format: f}), `"app.tasks"`, `"`+f+`"`)
		wantMisuse(t, "app value format "+f, defineValue(t, appValue{format: f}), `"app.tasks"`, `"`+f+`"`)
		if f != "" && !strings.HasPrefix(f, "bolttable.") {
			continue
		}
		wantMisuse(t, "OrderedKey format "+f, defineKey(t, uint64Ordered(bolttable.OrderedKeyOptions{Format: f})), `"app.tasks"`, `"`+f+`"`)
	}
	wantMisuse(t, "OrderedKey with a library format",
		defineKey(t, uint64Ordered(bolttable.OrderedKeyOptions{Format: "bolttable.uint64"})), `"app.tasks"`, `"bolttable.uint64"`)
	for _, r := range badRevisions {
		wantMisuse(t, "app key revision "+r, defineKey(t, appKey{format: "dev.app.key", revision: r}), `"app.tasks"`, `"`+r+`"`)
		wantMisuse(t, "app value revision "+r, defineValue(t, appValue{format: "dev.app.row", revision: r}), `"app.tasks"`, `"`+r+`"`)
		wantMisuse(t, "JSON revision "+r, defineValue(t, bolttable.JSON[row](bolttable.JSONOptions{Revision: r})), `"app.tasks"`, `"`+r+`"`)
		wantMisuse(t, "OrderedKey revision "+r,
			defineKey(t, uint64Ordered(bolttable.OrderedKeyOptions{Format: "dev.app.key", Revision: r})), `"app.tasks"`, `"`+r+`"`)
	}
	for _, r := range []string{"", "1", goodRevision} {
		if err := defineKey(t, appKey{format: "dev.app.key", revision: r}); err != nil {
			t.Errorf("app key revision %q: %v", r, err)
		}
		if err := defineValue(t, appValue{format: strings.Repeat("f", 128), revision: r}); err != nil {
			t.Errorf("app value revision %q: %v", r, err)
		}
	}
	tasks := func(t *testing.T) *bolttable.Table[uint64, row] {
		return mustTable(t, codecNamespace(t), 1, "tasks", bolttable.TableOptions{ID: "app.tasks"})
	}
	entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
	var suggested []string
	for range 2 {
		_, err := bolttable.DefineIndex(tasks(t), "by_n", bolttable.IndexOptions{}, entries)
		wantMisuse(t, "index with an empty Revision", err, `"app.tasks"`, `"by_n"`)
		m := pasteRevision.FindStringSubmatch(fmt.Sprint(err))
		if m == nil {
			t.Fatalf("%v carries no revision to paste", err)
		}
		suggested = append(suggested, m[1])
	}
	if suggested[0] == suggested[1] {
		t.Errorf("two refusals suggested the same revision %q", suggested[0])
	}
	if _, err := bolttable.DefineIndex(tasks(t), "by_n", bolttable.IndexOptions{Revision: suggested[0]}, entries); err != nil {
		t.Errorf("the suggested revision %q: %v", suggested[0], err)
	}
	for _, r := range badRevisions {
		_, err := bolttable.DefineIndex(tasks(t), "by_r", bolttable.IndexOptions{Revision: r}, entries)
		wantMisuse(t, "index revision "+r, err, `"app.tasks"`, `"`+r+`"`)
	}
	weight := func(uint64, *row) (int64, error) { return 1, nil }
	_, err := bolttable.DefineCounter(tasks(t), "count", bolttable.CounterOptions{}, weight)
	wantMisuse(t, "counter with an empty Revision", err, `"app.tasks"`, `"count"`)
	if pasteRevision.FindStringSubmatch(fmt.Sprint(err)) == nil {
		t.Errorf("%v carries no revision to paste", err)
	}
	for _, r := range badRevisions {
		_, err := bolttable.DefineCounter(tasks(t), "count", bolttable.CounterOptions{Revision: r}, weight)
		wantMisuse(t, "counter revision "+r, err, `"app.tasks"`, `"`+r+`"`)
	}
	pair := func(t *testing.T) (tb, children *bolttable.Table[uint64, row]) {
		ns := codecNamespace(t)
		return mustTable(t, ns, 1, "tasks", bolttable.TableOptions{ID: "app.tasks"}), mustTable(t, ns, 2, "subtasks", bolttable.TableOptions{ID: "app.subtasks"})
	}
	prefix := func(uint64) []byte { return nil }
	tb, children := pair(t)
	_, err = bolttable.DefineCascadePrefix(tb, children, "subtasks", prefix, bolttable.CascadeOptions[uint64, uint64, row]{})
	wantMisuse(t, "cascade with an empty Revision", err, `"app.tasks"`, `"subtasks"`)
	if pasteRevision.FindStringSubmatch(fmt.Sprint(err)) == nil {
		t.Errorf("%v carries no revision to paste", err)
	}
	for _, r := range badRevisions {
		tb, children := pair(t)
		_, err := bolttable.DefineCascadePrefix(tb, children, "subtasks", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: r})
		wantMisuse(t, "cascade revision "+r, err, `"app.tasks"`, `"`+r+`"`)
	}
	wantMisuse(t, "OrderedKey without appendKey", defineKey(t, bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.key"},
		nil, func(r *ordkey.Reader) (uint64, error) { return r.ReadUint64() })), `"app.tasks"`)
	wantMisuse(t, "OrderedKey without parseKey", defineKey(t, bolttable.OrderedKey[uint64](bolttable.OrderedKeyOptions{Format: "dev.app.key"},
		ordkey.AppendUint64, nil)), `"app.tasks"`)
}

func TestCompositeRevisions(t *testing.T) {
	for _, c := range []struct {
		name, got, want string
	}{
		{"JSON a", bolttable.JSON[row](bolttable.JSONOptions{Revision: "a"}).Revision(), "a+j1"},
		{"JSON empty", bolttable.JSON[row](bolttable.JSONOptions{}).Revision(), "+j1"},
		{"OrderedKey a", uint64Ordered(bolttable.OrderedKeyOptions{Format: "dev.app.key", Revision: "a"}).Revision(), "a+o1"},
		{"OrderedKey empty", uint64Ordered(bolttable.OrderedKeyOptions{Format: "dev.app.key"}).Revision(), "+o1"},
	} {
		if c.got != c.want {
			t.Errorf("%s: Revision() = %q, want %q", c.name, c.got, c.want)
		}
	}
	if f := bolttable.JSON[row](bolttable.JSONOptions{}).Format(); f != "bolttable.json" {
		t.Errorf("JSON Format() = %q", f)
	}
	if f := uint64Ordered(bolttable.OrderedKeyOptions{Format: "dev.app.key"}).Format(); f != "dev.app.key" {
		t.Errorf("OrderedKey Format() = %q", f)
	}
}

func TestDefineTableAcceptsCompositeRevisions(t *testing.T) {
	k := uint64Ordered(bolttable.OrderedKeyOptions{Format: "dev.app.key", Revision: goodRevision})
	v := bolttable.JSON[row](bolttable.JSONOptions{Revision: goodRevision})
	if _, err := bolttable.DefineTable(codecNamespace(t), 1, "tasks", k, v, bolttable.TableOptions{ID: "app.tasks"}); err != nil {
		t.Fatalf("DefineTable: %v", err)
	}
	for _, r := range []string{k.Revision(), v.Revision()} {
		if len(r) != 67 || !strings.Contains(r, "+") {
			t.Errorf("reported revision %q is not the 67-byte composite", r)
		}
	}
}

// The embedders below are app codecs that inherit a library codec's
// methods, the unexported ones included, and override one exported method.
type embedsUint64 struct{ bolttable.Uint64Key }

func (embedsUint64) ParseKey(b []byte) (uint64, error) { return binary.BigEndian.Uint64(b), nil }

type embedsBytes struct{ bolttable.BytesKey }

func (embedsBytes) ParseKey(b []byte) ([]byte, error) { return b, nil }

type embedsJSON struct{ bolttable.Codec[row] }

func (embedsJSON) Decode(b []byte, v *row) error { return json.Unmarshal(b, v) }

type ownUint64 struct{ embedsUint64 }

func (ownUint64) Format() string { return "dev.app.uint64" }

type ownBytes struct{ embedsBytes }

func (ownBytes) Format() string { return "dev.app.bytes" }

type ownJSON struct{ embedsJSON }

func (ownJSON) Format() string   { return "dev.app.json" }
func (ownJSON) Revision() string { return "1" }

// inheritedRevisionJSON keeps JSON's composite revision, which an app
// codec may not report.
type inheritedRevisionJSON struct{ embedsJSON }

func (inheritedRevisionJSON) Format() string { return "dev.app.json" }

func TestLibraryCodecClassIsByConcreteType(t *testing.T) {
	ns := func() *bolttable.Namespace { return codecNamespace(t) }
	jsonRow := bolttable.JSON[row](bolttable.JSONOptions{})
	opts := bolttable.TableOptions{ID: "app.tasks"}

	_, err := bolttable.DefineTable(ns(), 1, "tasks", embedsUint64{}, jsonRow, opts)
	wantMisuse(t, "Uint64Key embedder", err, `"app.tasks"`, `"bolttable.uint64"`)
	_, err = bolttable.DefineTable(ns(), 1, "tasks", embedsBytes{}, jsonRow, opts)
	wantMisuse(t, "BytesKey embedder", err, `"app.tasks"`, `"bolttable.bytes"`)
	_, err = bolttable.DefineTable(ns(), 1, "tasks", bolttable.Uint64Key{}, embedsJSON{jsonRow}, opts)
	wantMisuse(t, "JSON embedder", err, `"app.tasks"`, `"bolttable.json"`)
	_, err = bolttable.DefineTable[uint64, row](ns(), 1, "tasks", &bolttable.Uint64Key{}, jsonRow, opts)
	wantMisuse(t, "pointer to Uint64Key", err, `"app.tasks"`, `"bolttable.uint64"`)
	_, err = bolttable.DefineTable(ns(), 1, "tasks", bolttable.Uint64Key{}, inheritedRevisionJSON{embedsJSON{jsonRow}}, opts)
	wantMisuse(t, "JSON embedder reporting the composite revision", err, `"app.tasks"`, `"+j1"`)

	if _, err := bolttable.DefineTable(ns(), 1, "tasks", ownUint64{}, jsonRow, opts); err != nil {
		t.Errorf("Uint64Key embedder with its own format: %v", err)
	}
	if _, err := bolttable.DefineTable(ns(), 1, "tasks", ownBytes{}, jsonRow, opts); err != nil {
		t.Errorf("BytesKey embedder with its own format: %v", err)
	}
	if _, err := bolttable.DefineTable(ns(), 1, "tasks", bolttable.Uint64Key{}, ownJSON{embedsJSON{jsonRow}}, opts); err != nil {
		t.Errorf("JSON embedder with its own format: %v", err)
	}
	if _, err := bolttable.DefineTable(ns(), 1, "tasks", bolttable.BytesKey{}, jsonRow, opts); err != nil {
		t.Errorf("plain BytesKey and JSON: %v", err)
	}
	if _, err := bolttable.DefineTable(ns(), 1, "tasks", bolttable.StringKey{}, jsonRow, opts); err != nil {
		t.Errorf("StringKey: %v", err)
	}
	if _, err := bolttable.DefineTable(ns(), 1, "tasks", bolttable.Int64Key{}, jsonRow, opts); err != nil {
		t.Errorf("Int64Key: %v", err)
	}
	if _, err := bolttable.DefineTable(ns(), 1, "tasks", bolttable.TimeKey{}, jsonRow, opts); err != nil {
		t.Errorf("TimeKey: %v", err)
	}
}

type anyRow struct {
	N   int64 `json:"n"`
	Any any   `json:"any"`
}

func TestJSONCodec(t *testing.T) {
	c := bolttable.JSON[anyRow](bolttable.JSONOptions{})
	v := anyRow{N: 9007199254740993, Any: map[string]any{"big": json.Number("9007199254740993")}}
	b, err := c.Append([]byte("prefix"), &v)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	want, _ := json.Marshal(&v)
	if string(b) != "prefix"+string(want) {
		t.Errorf("Append = %q, want the prefix and %q", b, want)
	}
	again, _ := c.Append(nil, &v)
	if string(again) != string(want) {
		t.Errorf("a second Append = %q, want %q", again, want)
	}

	var got anyRow
	if err := c.Decode(want, &got); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !reflect.DeepEqual(got, v) {
		t.Errorf("Decode = %#v, want %#v (any members keep their numbers)", got, v)
	}
	for _, bad := range []string{`{"n":1} {}`, `{"n":1}x`, `{"n":"x"}`, ``} {
		var r anyRow
		if err := c.Decode([]byte(bad), &r); err == nil {
			t.Errorf("Decode(%q) answered no error", bad)
		}
	}
	if err := c.Decode([]byte(`{"n":1}`+"\n"), new(anyRow)); err != nil {
		t.Errorf("Decode with trailing white space: %v", err)
	}
	if !errors.Is(defineValue(t, bolttable.JSON[row](bolttable.JSONOptions{Revision: "a+b"})), bolttable.ErrMisuse) {
		t.Error("a JSON codec whose declared revision holds + was accepted")
	}
}

// tagSet is a set held as a slice, so every order of its tags means the
// same set.
type tagSet struct {
	Tags []string `json:"tags"`
}

func (s tagSet) Canonical() tagSet { return tagSet{Tags: slices.Sorted(slices.Values(s.Tags))} }

type pointerSet struct {
	Tags []string `json:"tags"`
}

func (s *pointerSet) Canonical() pointerSet {
	return pointerSet{Tags: slices.Sorted(slices.Values(s.Tags))}
}

type tagRow struct {
	Tags []string `json:"tags"`
}

type privateTags struct{ tags []string }

func (s *privateTags) MarshalJSON() ([]byte, error) { return json.Marshal(s.tags) }

func (s privateTags) Canonical() privateTags {
	return privateTags{tags: slices.Sorted(slices.Values(s.tags))}
}

func (r tagRow) Canonical() *tagRow { return &tagRow{Tags: slices.Sorted(slices.Values(r.Tags))} }

var (
	_ bolttable.Canonical[tagSet]  = tagSet{}
	_ bolttable.Canonical[*tagRow] = (*tagRow)(nil)
)

func TestJSONEncodesCanonicalValueTypes(t *testing.T) {
	var nilRow *tagRow
	for _, c := range []struct {
		name   string
		append func() ([]byte, error)
		want   string
	}{
		{"a value type", func() ([]byte, error) {
			return bolttable.JSON[tagSet](bolttable.JSONOptions{}).Append(nil, &tagSet{Tags: []string{"b", "a"}})
		}, `{"tags":["a","b"]}`},
		{"a value type whose pointer has the JSON form", func() ([]byte, error) {
			return bolttable.JSON[privateTags](bolttable.JSONOptions{}).Append(nil, &privateTags{tags: []string{"b", "a"}})
		}, `["a","b"]`},
		{"a Canonical declared on the pointer", func() ([]byte, error) {
			return bolttable.JSON[pointerSet](bolttable.JSONOptions{}).Append(nil, &pointerSet{Tags: []string{"b", "a"}})
		}, `{"tags":["b","a"]}`},
		{"a pointer type", func() ([]byte, error) {
			v := &tagRow{Tags: []string{"b", "a"}}
			return bolttable.JSON[*tagRow](bolttable.JSONOptions{}).Append(nil, &v)
		}, `{"tags":["b","a"]}`},
		{"a nil value of a value type", func() ([]byte, error) {
			return bolttable.JSON[tagSet](bolttable.JSONOptions{}).Append(nil, nil)
		}, "null"},
		{"a nil value of a plain type", func() ([]byte, error) {
			return bolttable.JSON[row](bolttable.JSONOptions{}).Append(nil, nil)
		}, "null"},
		{"a nil row of a pointer type", func() ([]byte, error) {
			return bolttable.JSON[*tagRow](bolttable.JSONOptions{}).Append(nil, &nilRow)
		}, "null"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if b, err := c.append(); string(b) != c.want || err != nil {
				t.Errorf("Append = %q, %v; want %s and no error", b, err, c.want)
			}
		})
	}
}

// zeroDescriptor is an app value codec whose Schema answers nothing.
type zeroDescriptor struct{ appValue }

func (zeroDescriptor) Schema() bolttable.Descriptor { return bolttable.Descriptor{} }

func TestDefineTableRefusesZeroDescriptor(t *testing.T) {
	wantMisuse(t, "a zero Descriptor", defineValue(t, zeroDescriptor{appValue{format: "dev.app.row"}}), `"app.tasks"`, "zero Descriptor")
}
