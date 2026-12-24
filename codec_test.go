package bolttable_test

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
)

// appKey is an app key codec whose format a case picks.
type appKey struct{ format string }

func (c appKey) Format() string { return c.format }

func (appKey) AppendKey(dst []byte, k uint64) []byte { return binary.BigEndian.AppendUint64(dst, k) }

func (appKey) ParseKey(b []byte) (uint64, error) { return binary.BigEndian.Uint64(b), nil }

// appValue is an app value codec whose format a case picks.
type appValue struct{ format string }

func (c appValue) Format() string { return c.format }

func (appValue) Append(dst []byte, v *row) ([]byte, error) { return json.Marshal(v) }

func (appValue) Decode(b []byte, v *row) error { return json.Unmarshal(b, v) }

func (appValue) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.row"))
}

func uint64Ordered(format string) bolttable.KeyCodec[uint64] {
	return bolttable.OrderedKey(format, ordkey.AppendUint64, (*ordkey.Reader).ReadUint64)
}

// codecNamespace is a fresh namespace for one DefineTable case.
func codecNamespace(t *testing.T) *bolttable.Namespace {
	t.Helper()
	return mustNamespace(t, mustSchema(t, "app"), "work", bolttable.NamespaceOptions{ID: "app.work"})
}

func defineKey(t *testing.T, k bolttable.KeyCodec[uint64]) error {
	t.Helper()
	_, err := bolttable.DefineTable(codecNamespace(t), "tasks", k, rowCodec(), bolttable.TableOptions{ID: "app.tasks"})
	return err
}

func defineValue(t *testing.T, v bolttable.Codec[row]) error {
	t.Helper()
	_, err := bolttable.DefineTable(codecNamespace(t), "tasks", bolttable.Uint64Key{}, v, bolttable.TableOptions{ID: "app.tasks"})
	return err
}

// TestCodecNames: an app's codec names its layout within the rules, and an
// index or counter its revision, which may be empty.
func TestCodecNames(t *testing.T) {
	for _, f := range []string{"", "Upper", strings.Repeat("a", 129), "a b", "a+b", "bolttable.x", "bolttable.uint64"} {
		wantMisuse(t, "app key format "+f, defineKey(t, appKey{format: f}), `"app.tasks"`, `"`+f+`"`)
		wantMisuse(t, "app value format "+f, defineValue(t, appValue{format: f}), `"app.tasks"`, `"`+f+`"`)
		wantMisuse(t, "OrderedKey format "+f, defineKey(t, uint64Ordered(f)), `"app.tasks"`, `"`+f+`"`)
	}
	if err := errors.Join(defineKey(t, appKey{format: "dev.app.key"}), defineKey(t, uint64Ordered("dev.app.key")), defineValue(t, appValue{format: strings.Repeat("f", 128)})); err != nil {
		t.Errorf("formats within the rules: %v", err)
	}
	wantMisuse(t, "OrderedKey without appendKey", defineKey(t, bolttable.OrderedKey("dev.app.key", nil, (*ordkey.Reader).ReadUint64)), `"app.tasks"`)
	wantMisuse(t, "OrderedKey without parseKey", defineKey(t, bolttable.OrderedKey[uint64]("dev.app.key", ordkey.AppendUint64, nil)), `"app.tasks"`)

	declare := func(r string) (index, counter error) {
		tb := mustTable(t, codecNamespace(t), "tasks", bolttable.TableOptions{ID: "app.tasks"})
		_, index = bolttable.DefineIndex(tb, "by_n", bolttable.IndexOptions{Revision: r}, func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil })
		tb = mustTable(t, codecNamespace(t), "tasks", bolttable.TableOptions{ID: "app.tasks"})
		_, counter = bolttable.DefineCounter(tb, "count", bolttable.CounterOptions{Revision: r}, func(uint64, *row) (int64, error) { return 1, nil })
		return index, counter
	}
	for _, r := range []string{"a+b", "a b", "é", strings.Repeat("r", 65), "a/b"} {
		index, counter := declare(r)
		wantMisuse(t, "index revision "+r, index, `"app.tasks"`)
		wantMisuse(t, "counter revision "+r, counter, `"app.tasks"`)
	}
	for _, r := range []string{"", "1", strings.Repeat("Az09._-", 10)[:64]} {
		if err := errors.Join(declare(r)); err != nil {
			t.Errorf("revision %q: %v", r, err)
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

func (ownJSON) Format() string { return "dev.app.json" }

type anyRow struct {
	N   int64 `json:"n"`
	Any any   `json:"any"`
}

func TestJSONCodec(t *testing.T) {
	c := bolttable.JSON[anyRow]()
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
	if b, err := c.Append(nil, nil); string(b) != "null" || err != nil {
		t.Errorf("Append of a nil value = %q, %v, want null", b, err)
	}
}

// zeroDescriptor is an app value codec whose Schema answers nothing.
type zeroDescriptor struct{ appValue }

func (zeroDescriptor) Schema() bolttable.Descriptor { return bolttable.Descriptor{} }

func TestDefineTableRefusesZeroDescriptor(t *testing.T) {
	wantMisuse(t, "a zero Descriptor", defineValue(t, zeroDescriptor{appValue{format: "dev.app.row"}}), `"app.tasks"`, "zero Descriptor")
}

// TestLibraryCodecClassIsByConcreteType: an app type that embeds a library
// codec is an app's codec, and needs a format of its own.
func TestLibraryCodecClassIsByConcreteType(t *testing.T) {
	jsonRow := bolttable.JSON[row]()
	define := func(k bolttable.KeyCodec[[]byte]) error {
		_, err := bolttable.DefineTable(codecNamespace(t), "tasks", k, jsonRow, bolttable.TableOptions{ID: "app.tasks"})
		return err
	}
	wantMisuse(t, "Uint64Key embedder", defineKey(t, embedsUint64{}), `"app.tasks"`, `"bolttable.uint64"`)
	wantMisuse(t, "pointer to Uint64Key", defineKey(t, &bolttable.Uint64Key{}), `"app.tasks"`, `"bolttable.uint64"`)
	wantMisuse(t, "BytesKey embedder", define(embedsBytes{}), `"app.tasks"`, `"bolttable.bytes"`)
	wantMisuse(t, "JSON embedder", defineValue(t, embedsJSON{jsonRow}), `"app.tasks"`, `"bolttable.json"`)
	if err := errors.Join(defineKey(t, ownUint64{}), define(ownBytes{}), defineValue(t, ownJSON{embedsJSON{jsonRow}})); err != nil {
		t.Errorf("embedders with formats of their own: %v", err)
	}
}
