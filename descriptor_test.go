package bolttable_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

type descInner struct {
	ID string `json:"id"`
}

type descEmbedded struct{ Promoted int32 }

// descDescribed has its own JSON form and names it.
type descDescribed struct{ v string }

func (d descDescribed) MarshalJSON() ([]byte, error)  { return json.Marshal(d.v) }
func (d *descDescribed) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, &d.v) }
func (descDescribed) SchemaDescriptor() string        { return "dev.app.described" }

type descNode struct {
	Next *descNode `json:"next"`
	Val  int       `json:"val"`
}

type descAll struct {
	descEmbedded
	Tagged    string `json:"tagged"`
	Skipped   string `json:"-"`
	hidden    string
	Nested    descInner            `json:"nested"`
	Items     []descInner          `json:"items"`
	ByName    map[string]descInner `json:"by_name"`
	Ptr       *int64               `json:"ptr"`
	Grid      [3]uint8             `json:"grid"`
	Blob      []byte               `json:"blob"`
	At        time.Time            `json:"at"`
	Described descDescribed        `json:"described"`
	Tree      descNode             `json:"tree"`
	Raw       json.RawMessage      `json:"raw"`
	Any       any                  `json:"any"`
	PtrElems  []*descInner         `json:"ptr_elems"`
	MetaHold  string               `json:"meta.hold"`
	Meta      struct {
		Hold string `json:"hold"`
	} `json:"meta"`
	Empty   string        `json:"empty,omitempty"`
	Zero    time.Time     `json:"zero,omitzero"`
	Both    []int         `json:"both,omitempty,omitzero"`
	Dur     time.Duration `json:"dur"`
	Num     json.Number   `json:"num"`
	Addr    netip.Addr    `json:"addr"`
	IntKeys map[int]bool  `json:"int_keys"`
	Plain   int           `json:"plain,omitzero"`
}

// Two embedded fields of one name at one depth hide each other, as in
// encoding/json; a tagged one at that depth wins.
type dupA struct{ X, T int }

type dupB struct {
	X int
	T int `json:"T"`
}

type dupHolder struct {
	dupA
	dupB
	Z int
}

func descriptorLines(t *testing.T, d bolttable.Descriptor) []string {
	t.Helper()
	return strings.Split(strings.TrimSuffix(d.String(), "\n"), "\n")
}

func TestJSONDescriptorPaths(t *testing.T) {
	want := []string{
		`(root) object`,
		`"Promoted" int32`,
		`"addr" opaque:netip.addr`,
		`"any" ?any`,
		`"at" opaque:time`,
		`"blob" ?bytes`,
		`"both" ?array omitempty omitzero`,
		`"both".[] int64`,
		`"by_name" ?map key=string`,
		`"by_name".{} object`,
		`"by_name".{}."id" string`,
		`"described" opaque:dev.app.described`,
		`"dur" int64`,
		`"empty" string omitempty`,
		`"grid" array len=3`,
		`"grid".[] uint8`,
		`"int_keys" ?map key=int64`,
		`"int_keys".{} bool`,
		`"items" ?array`,
		`"items".[] object`,
		`"items".[]."id" string`,
		`"meta" object`,
		`"meta"."hold" string`,
		`"meta.hold" string`,
		`"nested" object`,
		`"nested"."id" string`,
		`"num" opaque:json.number`,
		`"plain" int64 omitzero`,
		`"ptr" ?int64`,
		`"ptr_elems" ?array`,
		`"ptr_elems".[] ?object`,
		`"ptr_elems".[]."id" string`,
		`"raw" ?raw`,
		`"tagged" string`,
		`"tree" object`,
		`"tree"."next" ?object`,
		`"tree"."next".^1`,
		`"tree"."val" int64`,
		`"zero" opaque:time omitzero(IsZero)`,
	}
	if got := descriptorLines(t, bolttable.JSON[descAll](bolttable.JSONOptions{}).Schema()); !slices.Equal(got, want) {
		t.Errorf("descAll:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	enc, err := json.Marshal(descAll{hidden: "h", Skipped: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(enc), `"h"`) || strings.Contains(string(enc), `"s"`) {
		t.Fatalf("encoding/json wrote the unexported or skipped field: %s", enc)
	}

	root := []string{`(root) object`, `"next" ?object`, `"next".^1`, `"val" int64`}
	if got := descriptorLines(t, bolttable.JSON[descNode](bolttable.JSONOptions{}).Schema()); !slices.Equal(got, root) {
		t.Errorf("descNode: %q, want %q", got, root)
	}
	if got := descriptorLines(t, bolttable.JSON[*[]time.Time](bolttable.JSONOptions{}).Schema()); !slices.Equal(got,
		[]string{`(root) ?array`, `[] opaque:time`}) {
		t.Errorf("*[]time.Time: %q", got)
	}

	// encoding/json is the oracle for which names a struct's members take.
	got := descriptorLines(t, bolttable.JSON[dupHolder](bolttable.JSONOptions{}).Schema())
	enc, err = json.Marshal(dupHolder{})
	if err != nil {
		t.Fatal(err)
	}
	var members map[string]any
	if err := json.Unmarshal(enc, &members); err != nil {
		t.Fatal(err)
	}
	var wantDup []string
	for _, name := range slices.Sorted(maps.Keys(members)) {
		wantDup = append(wantDup, fmt.Sprintf("%q int64", name))
	}
	if !slices.Equal(got[1:], wantDup) {
		t.Errorf("dupHolder: %q, want the members encoding/json writes, %q", got[1:], wantDup)
	}
}

type embInner struct{ A, B int }

type embDeep struct{ embInner }

type embTagged struct {
	C int `json:"c"`
}

type embPtr struct{ D int }

type unexportedEmb struct{ E int }

// oracleShape holds encoding/json's resolution cases: a shallower field
// and a tagged one winning, an embedded pointer, a tagged embedded struct,
// a struct promoted through an unexported embedded type and a "-" name.
type oracleShape struct {
	embInner
	embDeep
	*embPtr
	unexportedEmb
	embTagged `json:"tagged_embed"`
	Named     embTagged `json:"named"`
	B         int       `json:"B"`
	Dash      int       `json:"-,"` //nolint:staticcheck // SA5008: the "-" name is the case under test
}

// selfEmbedded embeds a pointer to itself, which a field walk visits once.
type selfEmbedded struct {
	*selfEmbedded
	N int
}

func TestJSONDescriptorNamesMatchEncodingJSON(t *testing.T) {
	testNamesMatch(t, oracleShape{embPtr: &embPtr{}})
	testNamesMatch(t, selfEmbedded{})
}

// testNamesMatch compares the descriptor's top-level members with the
// ones encoding/json writes for v, whose fields hold no omitted value.
func testNamesMatch[V any](t *testing.T, v V) {
	t.Helper()
	enc, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var members map[string]any
	if err := json.Unmarshal(enc, &members); err != nil {
		t.Fatal(err)
	}
	want := slices.Sorted(maps.Keys(members))
	var got []string
	for _, line := range descriptorLines(t, bolttable.JSON[V](bolttable.JSONOptions{}).Schema())[1:] {
		q, err := strconv.QuotedPrefix(line)
		if err != nil {
			t.Fatalf("line %q: %v", line, err)
		}
		if line[len(q)] == ' ' {
			name, _ := strconv.Unquote(q)
			got = append(got, name)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("%T: the descriptor's members are %q; encoding/json writes %q", v, got, want)
	}
}

type withChan struct {
	C chan int `json:"c"`
}
type withFunc struct {
	F func() `json:"f"`
}
type withComplex struct {
	Z complex128 `json:"z"`
}

// undescribed has its own JSON form and does not name it.
type undescribed struct{}

func (undescribed) MarshalJSON() ([]byte, error) { return []byte("1"), nil }

type withMarshaler struct {
	M undescribed `json:"m"`
}

// undescribedText has its own text form and does not name it.
type undescribedText struct{}

func (*undescribedText) UnmarshalText([]byte) error { return nil }

type withText struct {
	T undescribedText `json:"t"`
}
type withStringOption struct {
	N int64 `json:"n,string"`
}
type withDeepChan struct {
	Items []struct {
		C chan int
	} `json:"items"`
}

// badName names its form outside the descriptor name rules.
type badName struct{ undescribed }

func (badName) SchemaDescriptor() string { return "Bad Name" }

type withBadName struct {
	B badName `json:"b"`
}
type withStructKey struct {
	M map[struct{ A int }]int `json:"m"`
}
type withInterface struct {
	S fmt.Stringer `json:"s"`
}

// withBadTag's tag name holds a backslash, which encoding/json documents
// no name for.
type withBadTag struct {
	W int `json:"we\\ird"` //nolint:staticcheck // SA5008: the malformed name is the case under test
}

func TestJSONDescriptorRefuses(t *testing.T) {
	for _, c := range []struct {
		name   string
		define func(*testing.T) error
		path   string
	}{
		{"channel", defineJSON[withChan], "withChan.C"},
		{"function", defineJSON[withFunc], "withFunc.F"},
		{"complex", defineJSON[withComplex], "withComplex.Z"},
		{"marshaler without SchemaDescriptor", defineJSON[withMarshaler], "withMarshaler.M"},
		{"text unmarshaler without SchemaDescriptor", defineJSON[withText], "withText.T"},
		{"string option", defineJSON[withStringOption], "withStringOption.N"},
		{"nested channel", defineJSON[withDeepChan], "withDeepChan.Items[].C"},
		{"invalid SchemaDescriptor name", defineJSON[withBadName], "withBadName.B"},
		{"map key encoding/json cannot write", defineJSON[withStructKey], "withStructKey.M"},
		{"interface with methods", defineJSON[withInterface], "withInterface.S"},
		{"tag name outside encoding/json's rules", defineJSON[withBadTag], "withBadTag.W"},
	} {
		wantMisuse(t, c.name, c.define(t), `"app.tasks"`, c.path)
	}
	if err := defineJSON[descAll](t); err != nil {
		t.Errorf("a describable type: %v", err)
	}
}

// defineJSON declares a table whose values are JSON of V.
func defineJSON[V any](t *testing.T) error {
	t.Helper()
	_, err := bolttable.DefineTable(codecNamespace(t), 1, "tasks", bolttable.Uint64Key{},
		bolttable.JSON[V](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.tasks"})
	return err
}

const digestEnv = "BOLTTABLE_TEST_PRINT_DIGEST"

func TestDescriptorIsDeterministic(t *testing.T) {
	d := bolttable.JSON[descAll](bolttable.JSONOptions{}).Schema()
	if os.Getenv(digestEnv) == "1" {
		fmt.Println("digest=" + d.Digest())
		return
	}
	again := bolttable.JSON[descAll](bolttable.JSONOptions{Revision: "other"}).Schema()
	if d != again || d.Digest() != again.Digest() {
		t.Errorf("two JSON calls gave %s and %s", d.Digest(), again.Digest())
	}
	if !strings.HasPrefix(d.Digest(), "sha256:") || len(d.Digest()) != len("sha256:")+64 {
		t.Errorf("Digest() = %q", d.Digest())
	}
	if d == bolttable.JSON[descNode](bolttable.JSONOptions{}).Schema() {
		t.Error("two types gave one descriptor")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDescriptorIsDeterministic$")
	cmd.Env = append(os.Environ(), digestEnv+"=1")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("second process: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "digest="+d.Digest()+"\n") {
		t.Errorf("a second process printed %q, want digest %s", out, d.Digest())
	}
}

func TestOpaqueDescriptorRules(t *testing.T) {
	for _, name := range []string{"", "Bad", "a b", strings.Repeat("a", 129), "a+b"} {
		if _, err := bolttable.OpaqueDescriptor(name); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("OpaqueDescriptor(%q): %v, want ErrMisuse", name, err)
		}
	}
	a := bolttable.Must(bolttable.OpaqueDescriptor("dev.app.cue"))
	if a != bolttable.Must(bolttable.OpaqueDescriptor("dev.app.cue")) {
		t.Error("two opaque descriptors of one name differ")
	}
	b := bolttable.Must(bolttable.OpaqueDescriptor(strings.Repeat("9", 128)))
	if a == b || a.Digest() == b.Digest() {
		t.Error("opaque descriptors of two names are equal")
	}
	if got := a.String(); got != "(root) opaque:dev.app.cue\n" {
		t.Errorf("String() = %q", got)
	}
	var zero bolttable.Descriptor
	if zero == a || zero.Digest() != "" || zero.String() != "" {
		t.Errorf("the zero Descriptor: Digest %q, String %q", zero.Digest(), zero.String())
	}
}

func TestPathString(t *testing.T) {
	for _, c := range []struct {
		p    bolttable.Path
		want string
	}{
		{bolttable.Path{}, ``},
		{bolttable.Member("meta").Member("hold"), `"meta"."hold"`},
		{bolttable.Member("meta.hold"), `"meta.hold"`},
		{bolttable.Member("items").Elem().Member("id"), `"items".[]."id"`},
		{bolttable.Member("tags").MapValue(), `"tags".{}`},
		{bolttable.Elem().MapValue(), `[].{}`},
		{bolttable.MapValue().Elem(), `{}.[]`},
		{bolttable.Member(`a"b`), `"a\"b"`},
		{bolttable.Member(""), `""`},
	} {
		if got := c.p.String(); got != c.want {
			t.Errorf("String() = %s, want %s", got, c.want)
		}
	}
	a, b := bolttable.Member("a").Member("b"), bolttable.Member("a")
	if a != b.Member("b") {
		t.Error("two equal paths compare unequal")
	}
	if bolttable.Member("a").Member("b") == bolttable.Member("a.b") {
		t.Error(`"a"."b" equals "a.b"`)
	}
	if bolttable.Member("ab") == bolttable.Member("a").Member("b") {
		t.Error(`"ab" equals "a"."b"`)
	}
}
