package bolttabletest_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

type weighted struct {
	W int64 `json:"w"`
}

// counterFixture declares app.items.weight, whose weight is a row's W
// except where change answers another.
func counterFixture(t *testing.T, revision string, change func(k uint64, w int64) int64) *bolttable.Counter[uint64, weighted] {
	t.Helper()
	s, err := bolttable.NewSchema("app")
	if err != nil {
		t.Fatal(err)
	}
	ns, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"})
	if err != nil {
		t.Fatal(err)
	}
	items, err := bolttable.DefineTable(ns, 'i', "items", bolttable.Uint64Key{}, bolttable.JSON[weighted](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.items"})
	if err != nil {
		t.Fatal(err)
	}
	c, err := bolttable.DefineCounter(items, "weight", bolttable.CounterOptions{Revision: revision}, func(k uint64, v *weighted) (int64, error) {
		if change != nil {
			return change(k, v.W), nil
		}
		return v.W, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var counterCases = []bolttabletest.IndexCase[uint64, weighted]{
	{Name: "a", Key: 1, Value: weighted{W: 3}},
	{Name: "b", Key: 2, Value: weighted{W: -4}},
	{Name: "zero", Key: 3, Value: weighted{W: 0}},
}

func TestGoldenCounterFailsOnChangedWeight(t *testing.T) {
	path := filepath.Join(t.TempDir(), "counter.json")
	run := func(c *bolttable.Counter[uint64, weighted]) func(testing.TB) {
		return func(tb testing.TB) { bolttabletest.GoldenCounter(tb, c, path, counterCases) }
	}
	plain := counterFixture(t, "1", nil)
	t.Setenv("UPDATE_GOLDEN", "1")
	wantPass(t, "the first write", record(t, run(plain)))
	text := string(readFile(t, path))
	for _, want := range []string{
		`"kind": "counter"`, `"name": "app.items.weight"`, `"revision": "1"`,
		`"weight": "-4"`, `"weight": "0"`, `"key": "0000000000000001"`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the file does not hold %s:\n%s", want, text)
		}
	}
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run", record(t, run(plain)))

	changed := counterFixture(t, "1", func(k uint64, w int64) int64 {
		if k == 2 {
			return 7
		}
		return w
	})
	wantFail(t, "a changed weight", record(t, run(changed)), `"b"`, "-4", "7", "declare a new revision", regenerate)
	t.Setenv("UPDATE_GOLDEN", "1")
	wantFail(t, "a rewrite under the same revision", record(t, run(changed)), `"b"`, "declare a new revision")
	if string(readFile(t, path)) != text {
		t.Error("a refused rewrite changed the file")
	}
	revised := counterFixture(t, "2", func(k uint64, w int64) int64 {
		if k == 2 {
			return 7
		}
		return w
	})
	wantPass(t, "a rewrite under a new revision", record(t, run(revised)))
	t.Setenv("UPDATE_GOLDEN", "")
	wantPass(t, "a plain run after it", record(t, run(revised)))
	if text := string(readFile(t, path)); !strings.Contains(text, `"weight": "7"`) || !strings.Contains(text, `"revision": "2"`) {
		t.Errorf("the rewritten file does not record revision 2 and weight 7:\n%s", text)
	}

	t.Run("a file of another counter", func(t *testing.T) {
		other := filepath.Join(t.TempDir(), "other.json")
		t.Setenv("UPDATE_GOLDEN", "1")
		wantPass(t, "the first write", record(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, revised, other, counterCases) }))
		edited := strings.Replace(string(readFile(t, other)), `"app.items.weight"`, `"app.items.other"`, 1)
		if err := os.WriteFile(other, []byte(edited), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("UPDATE_GOLDEN", "")
		wantFail(t, "another name", record(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, revised, other, counterCases) }),
			"app.items.other", regenerate)
	})
}

// countingCodec is a parent value codec that counts every encode and
// decode, so a helper that reads or writes a parent row shows.
type countingCodec struct{ calls *atomic.Int64 }

func (countingCodec) Format() string   { return "dev.test.parent" }
func (countingCodec) Revision() string { return "1" }
func (c countingCodec) Append(dst []byte, v *weighted) ([]byte, error) {
	c.calls.Add(1)
	return json.Marshal(v)
}

func (c countingCodec) Decode(b []byte, v *weighted) error {
	c.calls.Add(1)
	return json.Unmarshal(b, v)
}

func (countingCodec) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.test.parent"))
}

// child is a child row naming its owner in Owner.
type child struct {
	Owner uint64 `json:"owner"`
	None  bool   `json:"none,omitempty"`
}

func childKey(owner, n uint64) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, owner), n)
}

// ownerFixture is a parent table app.users and a child table app.posts,
// keyed by the owner's key and a number, with one cascade named posts:
// a prefix cascade or one through the child index by_owner, naming its
// owner by Owner (from the row), by OwnerKey (from the key) or by
// neither. A child whose None is set, or under OwnerKey whose number is
// 9, has no owner; shift names, for child 1 of owner 1, the owner
// 1 + shift instead.
type ownerFixture struct {
	users   *bolttable.Table[uint64, weighted]
	posts   *bolttable.Table[[]byte, child]
	cascade *bolttable.Cascade
	calls   *atomic.Int64
}

func newOwnerFixture(t *testing.T, viaIndex bool, by, revision string, shift uint64) *ownerFixture {
	t.Helper()
	f := &ownerFixture{calls: new(atomic.Int64)}
	s, err := bolttable.NewSchema("app")
	if err != nil {
		t.Fatal(err)
	}
	ns, err := s.Namespace("app", bolttable.NamespaceOptions{ID: "app"})
	if err != nil {
		t.Fatal(err)
	}
	if f.users, err = bolttable.DefineTable(ns, 'u', "users", bolttable.Uint64Key{}, countingCodec{f.calls}, bolttable.TableOptions{ID: "app.users"}); err != nil {
		t.Fatal(err)
	}
	if f.posts, err = bolttable.DefineTable(ns, 'p', "posts", bolttable.BytesKey{}, bolttable.JSON[child](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.posts"}); err != nil {
		t.Fatal(err)
	}
	named := func(owner, n uint64, none bool) (uint64, bool, error) {
		if none {
			return 0, false, nil
		}
		if owner == 1 && shift != 0 && n == 1 {
			owner += shift
		}
		return owner, true, nil
	}
	o := bolttable.CascadeOptions[uint64, []byte, child]{Revision: revision}
	switch by {
	case "Owner":
		o.Owner = func(k []byte, v *child) (uint64, bool, error) {
			return named(v.Owner, binary.BigEndian.Uint64(k[8:]), v.None)
		}
	case "OwnerKey":
		o.OwnerKey = func(k []byte) (uint64, bool, error) {
			owner := binary.BigEndian.Uint64(k)
			n := binary.BigEndian.Uint64(k[8:])
			return named(owner, n, n == 9)
		}
	}
	prefix := func(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }
	if viaIndex {
		ix, err := bolttable.DefineIndex(f.posts, "by_owner", bolttable.IndexOptions{Revision: "1"}, func(_ []byte, v *child) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: binary.BigEndian.AppendUint64(nil, v.Owner)}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		f.cascade, err = bolttable.DefineCascadeIndex(f.users, ix, "posts", prefix, o)
		if err != nil {
			t.Fatal(err)
		}
	} else if f.cascade, err = bolttable.DefineCascadePrefix(f.users, f.posts, "posts", prefix, o); err != nil {
		t.Fatal(err)
	}
	return f
}

func ownerCases(none bool) []bolttabletest.IndexCase[[]byte, child] {
	cases := []bolttabletest.IndexCase[[]byte, child]{
		{Name: "a", Key: childKey(1, 1), Value: child{Owner: 1}},
		{Name: "b", Key: childKey(1, 2), Value: child{Owner: 1}},
		{Name: "c", Key: childKey(2, 1), Value: child{Owner: 2}},
	}
	if none {
		cases = append(cases, bolttabletest.IndexCase[[]byte, child]{Name: "orphan", Key: childKey(5, 9), Value: child{Owner: 5, None: true}})
	}
	return cases
}

func TestGoldenOwnerFailsOnChangedOwner(t *testing.T) {
	for _, viaIndex := range []bool{false, true} {
		for _, by := range []string{"Owner", "OwnerKey"} {
			t.Run(fmt.Sprintf("index %v by %s", viaIndex, by), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "owner.json")
				run := func(f *ownerFixture, path string, cases []bolttabletest.IndexCase[[]byte, child]) func(testing.TB) {
					return func(tb testing.TB) { bolttabletest.GoldenOwner(tb, f.users, f.posts, f.cascade, path, cases) }
				}
				f := newOwnerFixture(t, viaIndex, by, "1", 0)
				t.Setenv("UPDATE_GOLDEN", "1")
				wantPass(t, "the first write", record(t, run(f, path, ownerCases(true))))
				text := string(readFile(t, path))
				for _, want := range []string{`"kind": "owner"`, `"name": "app.posts"`, `"owner": "0000000000000001"`, `"owner": null`} {
					if !strings.Contains(text, want) {
						t.Errorf("the file does not hold %s:\n%s", want, text)
					}
				}
				t.Setenv("UPDATE_GOLDEN", "")
				wantPass(t, "a plain run", record(t, run(f, path, ownerCases(true))))
				if n := f.calls.Load(); n != 0 {
					t.Errorf("the helper encoded or decoded %d parent rows, want none", n)
				}

				shifted := newOwnerFixture(t, viaIndex, by, "1", 1)
				wantFail(t, "an owner naming another parent", record(t, run(shifted, path, ownerCases(true))), `"a"`, "declare a new revision", regenerate)
				t.Setenv("UPDATE_GOLDEN", "1")
				wantFail(t, "a rewrite under the same revision", record(t, run(shifted, path, ownerCases(true))), `"a"`)
				fresh := filepath.Join(t.TempDir(), "fresh.json")
				wantFail(t, "an owner whose parent's walk misses the child", record(t, run(shifted, fresh, ownerCases(true))), `"a"`)
				wantPass(t, "a rewrite under a new revision", record(t, run(newOwnerFixture(t, viaIndex, by, "2", 0), path, ownerCases(true))))
				t.Setenv("UPDATE_GOLDEN", "")
				wantPass(t, "a plain run after it", record(t, run(newOwnerFixture(t, viaIndex, by, "2", 0), path, ownerCases(true))))

				t.Setenv("UPDATE_GOLDEN", "1")
				owned := append(ownerCases(true), bolttabletest.IndexCase[[]byte, child]{Name: "owned", Key: childKey(5, 2), Value: child{Owner: 5}})
				wantFail(t, "a recorded parent whose walk reaches an ownerless child", record(t, run(f, filepath.Join(t.TempDir(), "owned.json"), owned)), `"orphan"`)
			})
		}
	}
	t.Run("a cascade with neither owner function", func(t *testing.T) {
		f := newOwnerFixture(t, false, "", "1", 0)
		t.Setenv("UPDATE_GOLDEN", "1")
		wantFail(t, "no owner", record(t, func(tb testing.TB) {
			bolttabletest.GoldenOwner(tb, f.users, f.posts, f.cascade, filepath.Join(t.TempDir(), "none.json"), ownerCases(false))
		}), "app.posts", "Owner")
	})
}

func TestGoldenDeclarationFilesAreOrderedAndReadBack(t *testing.T) {
	t.Setenv("UPDATE_GOLDEN", "1")
	reversed := func(cs []bolttabletest.IndexCase[uint64, weighted]) []bolttabletest.IndexCase[uint64, weighted] {
		out := slices.Clone(cs)
		slices.Reverse(out)
		return out
	}
	c := counterFixture(t, "1", nil)
	var files [][]byte
	for _, cases := range [][]bolttabletest.IndexCase[uint64, weighted]{counterCases, reversed(counterCases)} {
		path := filepath.Join(t.TempDir(), "counter.json")
		wantPass(t, "a counter write", record(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, c, path, cases) }))
		files = append(files, readFile(t, path))
	}
	if !bytes.Equal(files[0], files[1]) {
		t.Errorf("two GoldenCounter runs over shuffled cases wrote different files:\n%s\n%s", files[0], files[1])
	}
	f := newOwnerFixture(t, false, "Owner", "1", 0)
	owners := ownerCases(true)
	files = nil
	for _, cases := range [][]bolttabletest.IndexCase[[]byte, child]{owners, {owners[3], owners[1], owners[0], owners[2]}} {
		path := filepath.Join(t.TempDir(), "owner.json")
		wantPass(t, "an owner write", record(t, func(tb testing.TB) {
			bolttabletest.GoldenOwner(tb, f.users, f.posts, f.cascade, path, cases)
		}))
		files = append(files, readFile(t, path))
	}
	if !bytes.Equal(files[0], files[1]) {
		t.Errorf("two GoldenOwner runs over shuffled cases wrote different files:\n%s\n%s", files[0], files[1])
	}

	path := filepath.Join(t.TempDir(), "counter.json")
	wantPass(t, "a counter write", record(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, c, path, counterCases) }))
	t.Setenv("UPDATE_GOLDEN", "")
	text := string(readFile(t, path))
	for _, bad := range []struct{ name, edit, want string }{
		{"an unknown member", `"version": 1,`, `"version": 1, "extra": 1,`},
		{"data after the object", "}\n", "}\n{}\n"},
		{"a weight that is a JSON number", `"weight": "3"`, `"weight": 3`},
		{"a weight that is not decimal", `"weight": "3"`, `"weight": "03"`},
		{"another kind", `"kind": "counter"`, `"kind": "owner"`},
	} {
		broken := filepath.Join(t.TempDir(), "broken.json")
		edited := strings.Replace(text, bad.edit, bad.want, 1)
		if edited == text {
			t.Fatalf("%s: the edit did not apply", bad.name)
		}
		if err := os.WriteFile(broken, []byte(edited), 0o600); err != nil {
			t.Fatal(err)
		}
		wantFail(t, bad.name, record(t, func(tb testing.TB) { bolttabletest.GoldenCounter(tb, c, broken, counterCases) }), regenerate)
	}
	wantFail(t, "two cases of one key", record(t, func(tb testing.TB) {
		bolttabletest.GoldenCounter(tb, c, filepath.Join(t.TempDir(), "dup.json"), append(slices.Clone(counterCases),
			bolttabletest.IndexCase[uint64, weighted]{Name: "again", Key: 1}))
	}), `"a"`, `"again"`)
}
