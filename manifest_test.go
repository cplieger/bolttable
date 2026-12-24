package bolttable_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// The helpers below build manifest bytes by the stored encoding's rules
// (minimal unsigned varints, length-delimited strings), as the tests'
// independent account of the encoding.

func uv(n int) []byte { return binary.AppendUvarint(nil, uint64(n)) }

func ld(b ...[]byte) []byte {
	body := bytes.Join(b, nil)
	return append(uv(len(body)), body...)
}

func lds(s string) []byte { return ld([]byte(s)) }

func cat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

// entry is one scoped entry: its scope and body.
func entry(scope string, body []byte) []byte { return cat(lds(scope), ld(body)) }

// section is a feature section of the given scoped entries.
func section(name string, entries ...[]byte) []byte {
	return cat(lds(name), ld(append(uv(len(entries)), bytes.Join(entries, nil)...)))
}

// opaqueDescriptor is the d1 bytes of OpaqueDescriptor(name): one member,
// the root, of kind opaque:<name>, not a fixed array, with no length, key
// or emission policy.
func opaqueDescriptor(name string) []byte {
	return cat(uv(1), lds(""), lds("opaque:"+name), []byte{0}, uv(0), lds(""), []byte{0, 0})
}

// tableEntry is a core table entry with no derived structure or
// reservation and an opaque value descriptor.
func tableEntry(id string, prefix byte, valueRevision, group, layout string) []byte {
	return cat(lds(id), ld([]byte{prefix}), lds("bolttable.uint64"), lds("1"), lds("dev.app.v"), lds(valueRevision),
		lds(group), uv(0), uv(0), []byte{1}, uv(1), ld(opaqueDescriptor(layout)))
}

func namespaceEntry(kind byte) []byte { return []byte{kind, 0, 0} }

// manifestBytes is a manifest of the given sections, then the trailing
// records item4.
func manifestBytes(id string, sections [][]byte, item4 []byte) (all []byte, digest [32]byte) {
	head := cat([]byte("btm2\x01"), lds(id), uv(len(sections)), bytes.Join(sections, nil))
	return cat(head, item4), sha256.Sum256(head)
}

func record(id, name string, silent, sealed byte, generation uint64) []byte {
	return cat(lds(id), []byte{silent, sealed}, binary.BigEndian.AppendUint64(nil, generation), lds(name))
}

// manifestSchema declares one clearable namespace of three tables, in the
// order given: pages removes a unique index, a cascade and an expiry, and
// keys, a JSON table, drops one member under its value codec revision and
// one under another revision, which records nothing.
func manifestSchema(t *testing.T, order []int) *bolttable.Schema {
	t.Helper()
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.c", Clearable: true})
	var pages, feeds *bolttable.Table[uint64, row]
	tables := []func(){
		func() {
			pages = defineOpaque(t, ns, 5, "pages", "app.c.pages", bolttable.TableOptions{}, "r1")
			for _, r := range []bolttable.Removal{
				{Kind: bolttable.RemoveExpiry, Name: "ttl", Revision: "1"},
				{Kind: bolttable.RemoveCascade, Name: "owns", Revision: "1"},
				{Kind: bolttable.RemoveIndex, Name: "by_slug", Revision: "a"},
			} {
				if err := pages.Remove(r); err != nil {
					t.Fatal(err)
				}
			}
		},
		func() {
			feeds = defineOpaque(t, ns, 6, "feeds", "app.c.feeds", bolttable.TableOptions{ClearGroup: "app.scan", Silent: true}, "")
		},
		func() {
			v := bolttable.JSON[keyRow](bolttable.JSONOptions{Revision: "r2", Dropped: []bolttable.Dropped{
				{Path: bolttable.Member("old"), Revision: "r1+j1"},
				{Path: bolttable.Member("hold"), Revision: "r2+j1"},
			}})
			if _, err := bolttable.DefineTable(ns, 7, "keys", bolttable.Uint64Key{}, v, bolttable.TableOptions{ID: "app.c.keys", Sealed: true}); err != nil {
				t.Fatal(err)
			}
		},
	}
	for _, i := range order {
		tables[i]()
	}
	// pages also holds a unique index, a counter and the cascade into
	// feeds, beside its reservations.
	entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
	if _, err := bolttable.DefineIndex(pages, "by_x", bolttable.IndexOptions{Unique: true, Revision: "u1"}, entries); err != nil {
		t.Fatal(err)
	}
	if _, err := bolttable.DefineCounter(pages, "hits", bolttable.CounterOptions{Revision: "h1"}, func(uint64, *row) (int64, error) { return 0, nil }); err != nil {
		t.Fatal(err)
	}
	_, err := bolttable.DefineCascadePrefix(pages, feeds, "page_feeds", u64, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c1"})
	mustCascade(t, err)
	return s
}

// keyRow is manifestSchema's keys value type.
type keyRow struct {
	Name string `json:"name"`
}

// keyRowDescriptor is keyRow's d1 bytes: the root object, then "name", a
// string.
func keyRowDescriptor() []byte {
	return cat(uv(2), lds(""), lds("object"), []byte{0}, uv(0), lds(""), []byte{0, 0},
		ld(cat(uv(5), []byte("nname"))), lds("string"), []byte{0}, uv(0), lds(""), []byte{0, 0})
}

// removalRecord is a removal's reservation record, with a cascade's parent
// table ID when parent is not empty.
func removalRecord(kind byte, name, revision, parent string) []byte {
	b := cat([]byte{'t', kind}, lds(name), lds(revision))
	if parent != "" {
		b = append(b, lds(parent)...)
	}
	return ld(b)
}

// dropRecord is a drop's reservation record: its path as typed segments,
// then its revision.
func dropRecord(segs []byte, revision string) []byte {
	return ld(cat([]byte{'m'}, ld(segs), lds(revision)))
}

// opaqueRow is an app value codec of revision revision whose descriptor
// is opaque, layout dev.app.v.
type opaqueRow struct{ appValue }

func (opaqueRow) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.v"))
}

func defineOpaque(t *testing.T, ns *bolttable.Namespace, prefix byte, name, id string, o bolttable.TableOptions, revision string) *bolttable.Table[uint64, row] {
	t.Helper()
	o.ID = id
	v := opaqueRow{appValue{format: "dev.app.v", revision: revision}}
	tb, err := bolttable.DefineTable(ns, prefix, name, bolttable.Uint64Key{}, v, o)
	if err != nil {
		t.Fatal(err)
	}
	return tb
}

// wantManifest is manifestSchema's manifest, built by the helpers above.
func wantManifest(generations ...uint64) ([]byte, [32]byte) {
	g := func(i int) uint64 {
		if i < len(generations) {
			return generations[i]
		}
		return 0
	}
	keys := cat(lds("app.c.keys"), ld([]byte{7}), lds("bolttable.uint64"), lds("1"), lds("bolttable.json"), lds("r2+j1"), lds(""),
		uv(0), uv(1), dropRecord(cat(uv(5), []byte("nhold")), "r2+j1"), []byte{1}, uv(1), ld(keyRowDescriptor()))
	pages := cat(lds("app.c.pages"), ld([]byte{5}), lds("bolttable.uint64"), lds("1"), lds("dev.app.v"), lds("r1"), lds(""),
		uv(2), indexIdentity('c', "app.c.pages", "hits", "h1"), indexIdentity('u', "app.c.pages", "by_x", "u1"),
		uv(2), removalRecord(1, "by_slug", "a", ""), removalRecord(3, "ttl", "1", ""), []byte{1}, uv(1), ld(opaqueDescriptor("dev.app.v")))
	cascade := cascadeIdentity("page_feeds", "app.c.pages", "app.c.feeds", nil, 0, "c1")
	core := section("core",
		entry("", cat([]byte{1}, uv(1), ld(cascade), uv(1), removalRecord(2, "owns", "1", "app.c.pages"))),
		entry("app.c.feeds", tableEntry("app.c.feeds", 6, "", "app.scan", "dev.app.v")),
		entry("app.c.keys", keys),
		entry("app.c.pages", pages),
	)
	item4 := cat(lds("cache"), uv(3),
		record("app.c.feeds", "feeds", 1, 0, g(0)), record("app.c.keys", "keys", 0, 1, g(1)), record("app.c.pages", "pages", 0, 0, g(2)))
	return manifestBytes("app.c", [][]byte{core}, item4)
}

const manifestGolden = "testdata/manifest.golden"

func TestManifestGoldenBytes(t *testing.T) {
	got := bolttable.EncodeManifest(manifestSchema(t, []int{0, 1, 2}), "app.c", map[string]uint64{"app.c.pages": 9})
	want, digest := wantManifest(0, 0, 9)
	if !bytes.Equal(got, want) {
		t.Fatalf("manifest\n%x\nwant, built by the helpers,\n%x", got, want)
	}
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(manifestGolden, []byte(hex.EncodeToString(got)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile(manifestGolden)
	if err != nil {
		t.Fatalf("%v; write it with UPDATE_GOLDEN=1 go test -run '^TestManifestGoldenBytes$' .", err)
	}
	if strings.TrimSpace(string(golden)) != hex.EncodeToString(got) {
		t.Errorf("%s differs from the encoding; regenerate with UPDATE_GOLDEN=1 go test -run '^TestManifestGoldenBytes$' .", manifestGolden)
	}
	if back, err := bolttable.ReencodeManifest("app.c", got); err != nil || !bytes.Equal(back, got) {
		t.Errorf("re-encoding gave %x, %v; want the stored bytes", back, err)
	}
	decls, err := manifestSchema(t, []int{0, 1, 2}).Declarations()
	if err != nil {
		t.Fatal(err)
	}
	if len(decls) != 1 || decls[0] != (bolttable.DeclarationDigest{Namespace: "app.c", Digest: digest, Declared: true}) {
		t.Errorf("Declarations() = %+v, want app.c's digest %s over items 1 to 3", decls, bolttable.FormatDigest(digest))
	}
}

func TestManifestEncodingIsCanonical(t *testing.T) {
	a := bolttable.EncodeManifest(manifestSchema(t, []int{0, 1, 2}), "app.c", nil)
	b := bolttable.EncodeManifest(manifestSchema(t, []int{2, 0, 1}), "app.c", nil)
	if !bytes.Equal(a, b) {
		t.Errorf("two declaration orders encode differently:\n%x\n%x", a, b)
	}
	declsA, errA := threeNamespaces(t, false).Declarations()
	declsB, errB := threeNamespaces(t, true).Declarations()
	if errA != nil || errB != nil || !slices.Equal(declsA, declsB) {
		t.Errorf("two namespace orders give %v, %v and %v, %v", declsA, errA, declsB, errB)
	}
}

// threeNamespaces declares three namespaces, in reverse when reversed.
func threeNamespaces(t *testing.T, reversed bool) *bolttable.Schema {
	t.Helper()
	s := mustSchema(t, "app")
	ids := []string{"app.a", "app.b", "app.c"}
	if reversed {
		slices.Reverse(ids)
	}
	for _, id := range ids {
		ns := mustNamespace(t, s, id[4:], bolttable.NamespaceOptions{ID: id, Clearable: id == "app.b"})
		defineOpaque(t, ns, id[len(id)-1], "t", id+".t", bolttable.TableOptions{}, "")
	}
	return s
}

// declarationsAgreeArms are TestDeclarationsAgree's arms over a file the
// schema s created, each given s's own declarations. A unit that adds a
// reader of a file's digests appends its arm from its own test file's init
// function.
var declarationsAgreeArms []func(t *testing.T, s *bolttable.Schema, want []bolttable.DeclarationDigest)

func TestDeclarationsAgree(t *testing.T) {
	s := threeNamespaces(t, false)
	decls, err := s.Declarations()
	if err != nil {
		t.Fatal(err)
	}
	if len(decls) != 3 {
		t.Fatalf("Declarations() = %+v", decls)
	}
	for i, id := range []string{"app.a", "app.b", "app.c"} {
		b := bolttable.EncodeManifest(s, id, nil)
		item4 := cat(lds(id[4:]), uv(1), record(id+".t", "t", 0, 0, 0))
		head := b[:len(b)-len(item4)]
		if d := decls[i]; d.Namespace != id || !d.Declared || d.Digest != sha256.Sum256(head) {
			t.Errorf("Declarations()[%d] = %+v, want %s declared with the digest of its items 1 to 3", i, d, id)
		}
	}
	for _, arm := range declarationsAgreeArms {
		arm(t, s, decls)
	}
	for _, d := range decls {
		text := bolttable.FormatDigest(d.Digest)
		back, err := bolttable.ParseDigest(text)
		if err != nil || back != d.Digest || len(text) != 71 || text != strings.ToLower(text) {
			t.Errorf("ParseDigest(FormatDigest(%x)) = %x, %v (%q)", d.Digest, back, err, text)
		}
		for _, bad := range []string{strings.ToUpper(text), "SHA256:" + text[7:], text[:70], text + "0", text[7:], "sha1:" + text[7:], text[:70] + "g"} {
			if _, err := bolttable.ParseDigest(bad); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("ParseDigest(%q): %v, want ErrMisuse", bad, err)
			}
		}
	}

	bad := mustSchema(t, "app")
	kept := mustNamespace(t, bad, "kept", bolttable.NamespaceOptions{ID: "app.kept"})
	defineOpaque(t, kept, 1, "t", "app.kept.t", bolttable.TableOptions{ClearGroup: "app.g"}, "")
	_, err = bad.Declarations()
	wantMisuse(t, "Declarations of a schema that does not seal", err, `"app.kept.t"`)
	if err != bad.Seal() {
		t.Error("Declarations did not answer Seal's error")
	}
}

func TestDigestIgnoresNonIdentityFields(t *testing.T) {
	digest := func(declare func(ns *bolttable.Namespace), clearable bool, nsName string) [32]byte {
		t.Helper()
		s := mustSchema(t, "app")
		declare(mustNamespace(t, s, nsName, bolttable.NamespaceOptions{ID: "app.n", Clearable: clearable}))
		decls, err := s.Declarations()
		if err != nil {
			t.Fatal(err)
		}
		return decls[0].Digest
	}
	table := func(prefix byte, name string, o bolttable.TableOptions, revision string) func(*bolttable.Namespace) {
		return func(ns *bolttable.Namespace) { defineOpaque(t, ns, prefix, name, "app.n.t", o, revision) }
	}
	base := digest(table(1, "t", bolttable.TableOptions{}, ""), true, "n")
	for _, c := range []struct {
		name string
		got  [32]byte
	}{
		{"Silent", digest(table(1, "t", bolttable.TableOptions{Silent: true}, ""), true, "n")},
		{"Sealed", digest(table(1, "t", bolttable.TableOptions{Sealed: true}, ""), true, "n")},
		{"table name", digest(table(1, "renamed", bolttable.TableOptions{}, ""), true, "n")},
		{"namespace name", digest(table(1, "t", bolttable.TableOptions{}, ""), true, "renamed")},
	} {
		if c.got != base {
			t.Errorf("a change of %s changed the digest", c.name)
		}
	}
	s := mustSchema(t, "app")
	defineOpaque(t, mustNamespace(t, s, "n", bolttable.NamespaceOptions{ID: "app.n", Clearable: true}), 1, "t", "app.n.t", bolttable.TableOptions{}, "")
	plain, moved := bolttable.EncodeManifest(s, "app.n", nil), bolttable.EncodeManifest(s, "app.n", map[string]uint64{"app.n.t": 7})
	if bytes.Equal(plain, moved) {
		t.Error("the generation is not stored")
	}
	item4 := len(cat(lds("n"), uv(1), record("app.n.t", "t", 0, 0, 0)))
	if !bytes.Equal(plain[:len(plain)-item4], moved[:len(moved)-item4]) {
		t.Error("the generation is stored inside items 1 to 3")
	}

	for _, c := range []struct {
		name string
		got  [32]byte
	}{
		{"namespace kind", digest(table(1, "t", bolttable.TableOptions{}, ""), false, "n")},
		{"prefix", digest(table(2, "t", bolttable.TableOptions{}, ""), true, "n")},
		{"value revision", digest(table(1, "t", bolttable.TableOptions{}, "r2"), true, "n")},
		{"ClearGroup", digest(table(1, "t", bolttable.TableOptions{ClearGroup: "app.g"}, ""), true, "n")},
		{"key codec", digest(func(ns *bolttable.Namespace) {
			if _, err := bolttable.DefineTable(ns, 1, "t", bolttable.BytesKey{}, opaqueRow{appValue{format: "dev.app.v"}}, bolttable.TableOptions{ID: "app.n.t"}); err != nil {
				t.Fatal(err)
			}
		}, true, "n")},
		{"descriptor", digest(func(ns *bolttable.Namespace) {
			if _, err := bolttable.DefineTable(ns, 1, "t", bolttable.Uint64Key{}, appValue{format: "dev.app.v"}, bolttable.TableOptions{ID: "app.n.t"}); err != nil {
				t.Fatal(err)
			}
		}, true, "n")},
		{"table ID", digest(func(ns *bolttable.Namespace) { defineOpaque(t, ns, 1, "t", "app.n.u", bolttable.TableOptions{}, "") }, true, "n")},
	} {
		if c.got == base {
			t.Errorf("a change of %s left the digest unchanged", c.name)
		}
	}
}

// storedManifest is a namespace app.n manifest of the given sections with
// one table record per table entry id given.
func storedManifest(sections [][]byte, tables ...string) []byte {
	item4 := cat(lds("n"), uv(len(tables)))
	for _, id := range tables {
		item4 = append(item4, record(id, "t", 0, 0, 0)...)
	}
	b, _ := manifestBytes("app.n", sections, item4)
	return b
}

func wantCorruptManifest(t *testing.T, name, key string, b []byte) {
	t.Helper()
	_, err := bolttable.ReencodeManifest(key, b)
	ce, ok := errors.AsType[*bolttable.CorruptError](err)
	if !ok || ce.What != bolttable.CorruptManifest || ce.Namespace != "[*]" {
		t.Errorf("%s: %v, want a *CorruptError CorruptManifest naming no namespace no schema declares", name, err)
	}
}

func TestManifestDecodeRoundTrip(t *testing.T) {
	core := section("core", entry("", namespaceEntry(0)), entry("app.n.t", tableEntry("app.n.t", 1, "", "", "dev.app.v")))
	unknown := section("zz", entry("", []byte("namespace body")), entry("app.n.t", []byte{0xff, 0}))
	for _, c := range []struct {
		name string
		b    []byte
	}{
		{"core", storedManifest([][]byte{core}, "app.n.t")},
		{"an unknown section kept whole", storedManifest([][]byte{core, unknown}, "app.n.t")},
		{"the golden manifest", func() []byte { b, _ := wantManifest(3, 4, 5); return b }()},
	} {
		key := "app.n"
		if c.name == "the golden manifest" {
			key = "app.c"
		}
		got, err := bolttable.ReencodeManifest(key, c.b)
		if err != nil || !bytes.Equal(got, c.b) {
			t.Errorf("%s: re-encoding gave %x, %v; want the stored bytes %x", c.name, got, err, c.b)
		}
	}
}

func TestUnreadableManifestRefuses(t *testing.T) {
	core := section("core", entry("", namespaceEntry(0)), entry("app.n.t", tableEntry("app.n.t", 1, "", "", "dev.app.v")))
	good := storedManifest([][]byte{core}, "app.n.t")
	nonMinimal := bytes.Replace(good, cat([]byte("btm2\x01"), lds("app.n"), uv(1)), cat([]byte("btm2\x01"), lds("app.n"), []byte{0x81, 0x00}), 1)
	for _, c := range []struct {
		name string
		b    []byte
	}{
		{"truncated", good[:len(good)-3]},
		{"empty", nil},
		{"a trailing byte", append(slices.Clone(good), 0)},
		{"a non-minimal varint", nonMinimal},
		{"a section repeated", storedManifest([][]byte{core, core}, "app.n.t")},
		{"sections out of order", storedManifest([][]byte{section("zz", entry("", nil)), core}, "app.n.t")},
		{"a scope repeated", storedManifest([][]byte{section("core", entry("", namespaceEntry(0)), entry("", namespaceEntry(0)))})},
		{"a scope repeated in another section", storedManifest([][]byte{core, section("zz", entry("x", nil), entry("x", nil))}, "app.n.t")},
		{"entries out of order", storedManifest([][]byte{section("core", entry("app.n.t", tableEntry("app.n.t", 1, "", "", "dev.app.v")), entry("", namespaceEntry(0)))}, "app.n.t")},
		{"a kind byte of 2", storedManifest([][]byte{section("core", entry("", namespaceEntry(2)))})},
		{"a trailing byte in the namespace-scoped entry", storedManifest([][]byte{section("core", entry("", append(namespaceEntry(0), 0)))})},
		{"no namespace-scoped entry", storedManifest([][]byte{section("core", entry("app.n.t", tableEntry("app.n.t", 1, "", "", "dev.app.v")))}, "app.n.t")},
		{"no core section", storedManifest(nil)},
		{"a table entry that does not split", storedManifest([][]byte{section("core", entry("", namespaceEntry(0)), entry("app.n.t", []byte{9}))}, "app.n.t")},
		{"a table entry under another scope", storedManifest([][]byte{section("core", entry("", namespaceEntry(0)), entry("app.n.t", tableEntry("app.n.u", 1, "", "", "dev.app.v")))}, "app.n.t")},
		{"a table record missing", storedManifest([][]byte{core})},
		{"a table record no entry scopes", storedManifest([][]byte{core}, "app.n.t", "app.n.u")},
		{"a Silent bit of 2", bytes.Replace(good, record("app.n.t", "t", 0, 0, 0), record("app.n.t", "t", 2, 0, 0), 1)},
	} {
		wantCorruptManifest(t, c.name, "app.n", c.b)
	}
	wantCorruptManifest(t, "keyed under another namespace ID", "app.other", good)

	index, expiry := removalRecord(1, "u", "a", ""), removalRecord(3, "ttl", "1", "")
	cascade := removalRecord(2, "owns", "1", "app.n.t")
	hold := dropRecord(cat(uv(5), []byte("nhold")), "r")
	for _, c := range []struct {
		name      string
		namespace [][]byte
		table     [][]byte
	}{
		{"table reservations out of order", nil, [][]byte{expiry, index}},
		{"a table reservation repeated", nil, [][]byte{index, index}},
		{"a drop after a removal", nil, [][]byte{index, hold}},
		{"a reservation of record kind x", nil, [][]byte{ld([]byte("x"))}},
		{"an empty reservation record", nil, [][]byte{ld(nil)}},
		{"a removal kind of 0", nil, [][]byte{removalRecord(0, "u", "a", "")}},
		{"a removal kind of 4", nil, [][]byte{removalRecord(4, "u", "a", "")}},
		{"a cascade reservation in a table entry", nil, [][]byte{cascade}},
		{"a removal with a trailing field", nil, [][]byte{removalRecord(1, "u", "a", "app.n.t")}},
		{"a removal without its revision", nil, [][]byte{ld(cat([]byte{'t', 1}, lds("u")))}},
		{"a drop at the root", nil, [][]byte{dropRecord(nil, "r")}},
		{"a drop path that does not split", nil, [][]byte{dropRecord([]byte{5, 'n'}, "r")}},
		{"a drop path with a cycle segment", nil, [][]byte{dropRecord(cat(uv(2), []byte{'c', 1}), "r")}},
		{"a drop path with an element payload", nil, [][]byte{dropRecord(cat(uv(2), []byte("ex")), "r")}},
		{"a drop without its revision", nil, [][]byte{ld(cat([]byte{'m'}, ld(cat(uv(5), []byte("nhold")))))}},
		{"an index reservation in the namespace entry", [][]byte{index}, nil},
		{"a cascade reservation without its parent", [][]byte{removalRecord(2, "owns", "1", "")}, nil},
		{"a drop in the namespace entry", [][]byte{hold}, nil},
		{"namespace reservations repeated", [][]byte{cascade, cascade}, nil},
	} {
		wantCorruptManifest(t, c.name, "app.n", reservedManifest(c.namespace, c.table))
	}
	wellFormed := reservedManifest([][]byte{cascade, removalRecord(2, "owns", "2", "app.n.t")},
		[][]byte{dropRecord(cat(uv(5), []byte("nhold"), uv(1), []byte("e")), "r"), index, expiry})
	if got, err := bolttable.ReencodeManifest("app.n", wellFormed); err != nil || !bytes.Equal(got, wellFormed) {
		t.Errorf("a manifest with every reservation record kind re-encoded to %x, %v; want the stored bytes %x", got, err, wellFormed)
	}
}

// reservedManifest is an app.n manifest of one table, app.n.t, whose
// namespace-scoped entry and table entry hold the reservation records
// given, as stored.
func reservedManifest(namespace, table [][]byte) []byte {
	ns := cat([]byte{0}, uv(0), uv(len(namespace)), bytes.Join(namespace, nil))
	tb := cat(lds("app.n.t"), ld([]byte{1}), lds("bolttable.uint64"), lds("1"), lds("dev.app.v"), lds(""), lds(""),
		uv(0), uv(len(table)), bytes.Join(table, nil), []byte{1}, uv(1), ld(opaqueDescriptor("dev.app.v")))
	return storedManifest([][]byte{section("core", entry("", ns), entry("app.n.t", tb))}, "app.n.t")
}

func TestUnknownManifestHeaderIsFormat(t *testing.T) {
	core := section("core", entry("", namespaceEntry(0)))
	good := storedManifest([][]byte{core})
	for _, header := range []string{"btm3\x01", "btm2\x02", "BTM2\x01"} {
		b := append([]byte(header), good[5:]...)
		if _, err := bolttable.ReencodeManifest("app.n", b); !errors.Is(err, bolttable.ErrFormat) || errors.Is(err, bolttable.ErrCorrupt) {
			t.Errorf("header %q: %v, want ErrFormat", header, err)
		}
	}
	if _, err := bolttable.ReencodeManifest("app.n", []byte("btm")); !errors.Is(err, bolttable.ErrCorrupt) {
		t.Errorf("a header cut short: %v, want CorruptManifest", err)
	}
}

// zeroDescriptor is an app value codec whose Schema answers nothing.
type zeroDescriptor struct{ appValue }

func (zeroDescriptor) Schema() bolttable.Descriptor { return bolttable.Descriptor{} }

func TestDefineTableRefusesZeroDescriptor(t *testing.T) {
	wantMisuse(t, "a zero Descriptor", defineValue(t, zeroDescriptor{appValue{format: "dev.app.row"}}), `"app.tasks"`, "zero Descriptor")
}

// indexIdentity is one derived structure of a core table entry: its kind
// byte, then its table ID, name and revision.
func indexIdentity(kind byte, table, name, revision string) []byte {
	return ld(cat([]byte{kind}, lds(table), lds(name), lds(revision)))
}

func TestCodecIdentityIsRecorded(t *testing.T) {
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.c", Clearable: true})
	tb, err := bolttable.DefineTable(ns, 5, "pages", bolttable.Uint64Key{}, opaqueRow{appValue{format: "dev.app.v", revision: "r1"}}, bolttable.TableOptions{ID: "app.c.pages"})
	if err != nil {
		t.Fatal(err)
	}
	entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
	for _, d := range []struct {
		name, revision string
		unique         bool
	}{{"zeta", "z1", false}, {"alpha", "a1", true}, {"beta", "b1", false}, {"aaa", "u2", true}} {
		if _, err := bolttable.DefineIndex(tb, d.name, bolttable.IndexOptions{Unique: d.unique, Revision: d.revision}, entries); err != nil {
			t.Fatal(err)
		}
	}
	derived := cat(uv(4),
		indexIdentity('i', "app.c.pages", "beta", "b1"), indexIdentity('i', "app.c.pages", "zeta", "z1"),
		indexIdentity('u', "app.c.pages", "aaa", "u2"), indexIdentity('u', "app.c.pages", "alpha", "a1"))
	table := cat(lds("app.c.pages"), ld([]byte{5}), lds("bolttable.uint64"), lds("1"), lds("dev.app.v"), lds("r1"),
		lds(""), derived, uv(0), []byte{1}, uv(1), ld(opaqueDescriptor("dev.app.v")))
	want := pagesManifest(table)
	got := bolttable.EncodeManifest(s, "app.c", nil)
	if !bytes.Equal(got, want) {
		t.Fatalf("manifest\n%x\nwant\n%x", got, want)
	}
	if back, err := bolttable.ReencodeManifest("app.c", got); err != nil || !bytes.Equal(back, got) {
		t.Errorf("re-encoding gave %x, %v; want the stored bytes", back, err)
	}
	swapped := cat(uv(2), indexIdentity('u', "app.c.pages", "a", "1"), indexIdentity('i', "app.c.pages", "b", "1"))
	repeated := cat(uv(2), indexIdentity('i', "app.c.pages", "a", "1"), indexIdentity('i', "app.c.pages", "a", "1"))
	unknown := cat(uv(1), indexIdentity('x', "app.c.pages", "a", "1"))
	otherTable := cat(uv(1), indexIdentity('i', "app.c.other", "a", "1"))
	for name, d := range map[string][]byte{"out of order": swapped, "repeated": repeated, "an unknown kind": unknown, "another table's": otherTable} {
		wantCorruptManifest(t, "derived structures "+name, "app.c", pagesManifest(bytes.Replace(table, derived, d, 1)))
	}
}

// pagesManifest is the manifest of namespace app.c holding the one table
// entry for app.c.pages.
func pagesManifest(table []byte) []byte {
	core := section("core", entry("", namespaceEntry(1)), entry("app.c.pages", table))
	b, _ := manifestBytes("app.c", [][]byte{core}, cat(lds("cache"), uv(1), record("app.c.pages", "pages", 0, 0, 0)))
	return b
}

// cascadeIdentity is one cascade's identity bytes: its name, parent and
// child table IDs, backing index (empty for a prefix cascade), owner kind
// byte and revision. A namespace-scoped entry holds each length-delimited.
func cascadeIdentity(name, parent, child string, backing []byte, owner byte, revision string) []byte {
	return cat(lds(name), lds(parent), lds(child), ld(backing), []byte{owner}, lds(revision))
}

func TestCounterAndCascadeIdentitiesAreRecorded(t *testing.T) {
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "cache", bolttable.NamespaceOptions{ID: "app.c", Clearable: true})
	other := mustNamespace(t, s, "kept", bolttable.NamespaceOptions{ID: "app.k"})
	table := func(ns *bolttable.Namespace, prefix byte, name, id string) *bolttable.Table[uint64, row] {
		tb, err := bolttable.DefineTable(ns, prefix, name, bolttable.Uint64Key{}, opaqueRow{appValue{format: "dev.app.v", revision: "r1"}}, bolttable.TableOptions{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return tb
	}
	pages, keys, feeds := table(ns, 5, "pages", "app.c.pages"), table(ns, 6, "keys", "app.c.keys"), table(ns, 7, "feeds", "app.c.feeds")
	users := table(other, 8, "users", "app.k.users")
	entries := func(uint64, *row) ([]bolttable.Entry, error) { return nil, nil }
	weight := func(uint64, *row) (int64, error) { return 0, nil }
	if _, err := bolttable.DefineCounter(pages, "hits", bolttable.CounterOptions{Revision: "h1"}, weight); err != nil {
		t.Fatal(err)
	}
	if _, err := bolttable.DefineCounter(pages, "bytes", bolttable.CounterOptions{Revision: "b1"}, weight); err != nil {
		t.Fatal(err)
	}
	if _, err := bolttable.DefineIndex(pages, "by_x", bolttable.IndexOptions{Unique: true, Revision: "u1"}, entries); err != nil {
		t.Fatal(err)
	}
	via, err := bolttable.DefineIndex(feeds, "by_page", bolttable.IndexOptions{Revision: "i1"}, entries)
	if err != nil {
		t.Fatal(err)
	}
	prefix := func(k uint64) []byte { return u64(k) }
	ownerKey := func(k uint64) (uint64, bool, error) { return k, true, nil }
	owner := func(k uint64, _ *row) (uint64, bool, error) { return k, true, nil }
	_, err = bolttable.DefineCascadePrefix(pages, keys, "page_keys", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c1", OwnerKey: ownerKey})
	mustCascade(t, err)
	_, err = bolttable.DefineCascadeIndex(pages, via, "page_feeds", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c2", Owner: owner})
	mustCascade(t, err)
	_, err = bolttable.DefineCascadePrefix(users, pages, "user_pages", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c3"})
	mustCascade(t, err)

	cascades := [][]byte{
		cascadeIdentity("page_keys", "app.c.pages", "app.c.keys", nil, 2, "c1"),
		cascadeIdentity("page_feeds", "app.c.pages", "app.c.feeds", cat(lds("app.c.feeds"), lds("by_page"), lds("i1")), 1, "c2"),
	}
	slices.SortFunc(cascades, bytes.Compare)
	nsEntry := cat([]byte{1}, uv(2), ld(cascades[0]), ld(cascades[1]), uv(0))
	plain := func(id string, prefix byte, derived []byte) []byte {
		return cat(lds(id), ld([]byte{prefix}), lds("bolttable.uint64"), lds("1"), lds("dev.app.v"), lds("r1"),
			lds(""), derived, uv(0), []byte{1}, uv(1), ld(opaqueDescriptor("dev.app.v")))
	}
	pagesDerived := cat(uv(3), indexIdentity('c', "app.c.pages", "bytes", "b1"), indexIdentity('c', "app.c.pages", "hits", "h1"),
		indexIdentity('u', "app.c.pages", "by_x", "u1"))
	build := func(nsEntry, pagesDerived []byte) []byte {
		core := section("core", entry("", nsEntry),
			entry("app.c.feeds", plain("app.c.feeds", 7, cat(uv(1), indexIdentity('i', "app.c.feeds", "by_page", "i1")))),
			entry("app.c.keys", plain("app.c.keys", 6, uv(0))),
			entry("app.c.pages", plain("app.c.pages", 5, pagesDerived)))
		b, _ := manifestBytes("app.c", [][]byte{core}, cat(lds("cache"), uv(3),
			record("app.c.feeds", "feeds", 0, 0, 0), record("app.c.keys", "keys", 0, 0, 0), record("app.c.pages", "pages", 0, 0, 0)))
		return b
	}
	want := build(nsEntry, pagesDerived)
	got := bolttable.EncodeManifest(s, "app.c", nil)
	if !bytes.Equal(got, want) {
		t.Fatalf("manifest\n%x\nwant\n%x", got, want)
	}
	if back, err := bolttable.ReencodeManifest("app.c", got); err != nil || !bytes.Equal(back, got) {
		t.Errorf("re-encoding gave %x, %v; want the stored bytes", back, err)
	}
	kept := bolttable.EncodeManifest(s, "app.k", nil)
	if !bytes.Contains(kept, ld(cascadeIdentity("user_pages", "app.k.users", "app.c.pages", nil, 0, "c3"))) {
		t.Errorf("app.k's manifest %x does not hold user_pages, whose parent it holds", kept)
	}
	nsWith := func(ids ...[]byte) []byte {
		b := cat([]byte{1}, uv(len(ids)))
		for _, id := range ids {
			b = cat(b, ld(id))
		}
		return cat(b, uv(0))
	}
	for name, ns := range map[string][]byte{
		"cascades out of order":          nsWith(cascades[1], cascades[0]),
		"a repeated cascade":             nsWith(cascades[0], cascades[0]),
		"an owner kind of 3":             nsWith(cascadeIdentity("a", "app.c.pages", "app.c.keys", nil, 3, "1")),
		"a parent outside the namespace": nsWith(cascadeIdentity("a", "app.k.users", "app.c.keys", nil, 0, "1")),
		"a backing index of another table": nsWith(cascadeIdentity("a", "app.c.pages", "app.c.keys",
			cat(lds("app.c.feeds"), lds("by_page"), lds("i1")), 0, "1")),
		"a cascade with trailing bytes": nsWith(cat(cascadeIdentity("a", "app.c.pages", "app.c.keys", nil, 0, "1"), []byte{0})),
	} {
		wantCorruptManifest(t, name, "app.c", build(ns, pagesDerived))
	}
	swapped := cat(uv(2), indexIdentity('u', "app.c.pages", "by_x", "u1"), indexIdentity('c', "app.c.pages", "hits", "h1"))
	wantCorruptManifest(t, "a counter after a unique index", "app.c", build(nsEntry, swapped))
}
