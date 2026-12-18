package bolttable_test

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// dropRow is the value type of the Dropped declaration cases: its JSON
// members are "Hold", "meta" (an object holding "keep"), "tags" and "n".
type dropRow struct {
	Hold string   `json:"Hold"`
	Meta dropMeta `json:"meta"`
	Tags []string `json:"tags"`
	N    int      `json:"n"`
}

type dropMeta struct {
	Keep int `json:"keep"`
}

// dropRevision is the value codec revision JSON reports for dropRow's
// declarations, JSONOptions.Revision "r".
const dropRevision = "r+j1"

// defineDropped declares app.tasks with dropRow values and drops.
func defineDropped(t *testing.T, drops ...bolttable.Dropped) error {
	t.Helper()
	v := bolttable.JSON[dropRow](bolttable.JSONOptions{Revision: "r", Dropped: drops})
	_, err := bolttable.DefineTable(codecNamespace(t), 1, "tasks", bolttable.Uint64Key{}, v, bolttable.TableOptions{ID: "app.tasks"})
	return err
}

// The arms over a removal the build also declares, and a RemoveIndex
// naming a stored non-unique index, need declared and stored indexes.
func TestRemoveMisuse(t *testing.T) {
	var nilTable *bolttable.Table[uint64, row]
	wantMisuse(t, "Remove on a nil table", nilTable.Remove(bolttable.Removal{Kind: bolttable.RemoveIndex, Name: "u", Revision: "a"}), `"u"`)

	for _, c := range []struct {
		name  string
		r     bolttable.Removal
		names []string
	}{
		{"kind 0", bolttable.Removal{Name: "u", Revision: "a"}, []string{`"u"`, "kind 0"}},
		{"kind 4", bolttable.Removal{Kind: 4, Name: "u", Revision: "a"}, []string{`"u"`, "kind 4"}},
		{"an empty name", bolttable.Removal{Kind: bolttable.RemoveIndex, Revision: "a"}, []string{`""`}},
		{"a name outside the ID rules", bolttable.Removal{Kind: bolttable.RemoveCascade, Name: "Owns", Revision: "a"}, []string{`"Owns"`}},
		{"an empty revision", bolttable.Removal{Kind: bolttable.RemoveExpiry, Name: "ttl"}, []string{`"ttl"`, "revision"}},
		{"a revision outside the rules", bolttable.Removal{Kind: bolttable.RemoveIndex, Name: "u", Revision: "a+b"}, []string{`"u"`, `"a+b"`}},
	} {
		s := mustSchema(t, "app")
		tb := defineOpaque(t, mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"}), 1, "tasks", "app.tasks", bolttable.TableOptions{}, "")
		refused := tb.Remove(c.r)
		wantMisuse(t, "Remove with "+c.name, refused, append([]string{`"app.tasks"`}, c.names...)...)
		if err := s.Seal(); !errors.Is(err, refused) {
			t.Errorf("%s: Seal after the refused Remove: %v, want the refusal %v", c.name, err, refused)
		}
	}

	s := mustSchema(t, "app")
	tb := defineOpaque(t, mustNamespace(t, s, "work", bolttable.NamespaceOptions{ID: "app.work"}), 1, "tasks", "app.tasks", bolttable.TableOptions{}, "")
	for _, r := range []bolttable.Removal{
		{Kind: bolttable.RemoveIndex, Name: "u", Revision: "a"},
		{Kind: bolttable.RemoveIndex, Name: "u", Revision: "b"},
		{Kind: bolttable.RemoveCascade, Name: "u", Revision: "a"},
		{Kind: bolttable.RemoveIndex, Name: "u", Revision: "a"},
	} {
		if err := tb.Remove(r); err != nil {
			t.Fatalf("Remove(%+v): %v, want the repeat refused at the seal", r, err)
		}
	}
	wantMisuse(t, "Seal with a removal repeated", s.Seal(), `"app.tasks"`, `"u"`, `"a"`)
	if _, err := s.Declarations(); err == nil {
		t.Error("Declarations after a refused seal answered no error")
	}
	wantMisuse(t, "Remove after the seal", tb.Remove(bolttable.Removal{Kind: bolttable.RemoveIndex, Name: "v", Revision: "a"}), `"app.tasks"`, "sealed")

	for _, c := range []struct {
		name  string
		drops []bolttable.Dropped
		names []string
	}{
		{"the root path", []bolttable.Dropped{{Revision: dropRevision}}, []string{"root"}},
		{"the root path under another revision", []bolttable.Dropped{{Revision: "q+j1"}}, []string{"root"}},
		{"an empty name", []bolttable.Dropped{{Path: bolttable.Member(""), Revision: dropRevision}}, []string{`""`}},
		{"an empty name below a member", []bolttable.Dropped{{Path: bolttable.Member("meta").Member(""), Revision: "q+j1"}}, []string{`"meta".""`}},
		{"an empty revision", []bolttable.Dropped{{Path: bolttable.Member("old")}}, []string{`"old"`, "revision"}},
		{"a declared member, folded", []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: dropRevision}}, []string{`"hold"`, "declares"}},
		{"a declared nested member, folded", []bolttable.Dropped{{Path: bolttable.Member("meta").Member("KEEP"), Revision: dropRevision}}, []string{`"meta"."KEEP"`}},
		{"a declared element", []bolttable.Dropped{{Path: bolttable.Member("tags").Elem(), Revision: dropRevision}}, []string{`"tags".[]`}},
		{"under a number", []bolttable.Dropped{{Path: bolttable.Member("n").Member("x"), Revision: dropRevision}}, []string{`"n"."x"`}},
		{"under an undeclared member", []bolttable.Dropped{{Path: bolttable.Member("gone").Member("x"), Revision: dropRevision}}, []string{`"gone"."x"`}},
		{"under a member matched only by folding", []bolttable.Dropped{{Path: bolttable.Member("Meta").Member("old"), Revision: dropRevision}}, []string{`"Meta"."old"`}},
		{"under a drop of another revision", []bolttable.Dropped{
			{Path: bolttable.Member("old"), Revision: "q+j1"},
			{Path: bolttable.Member("old").Member("token"), Revision: dropRevision},
		}, []string{`"old"."token"`}},
		{"a drop repeated", []bolttable.Dropped{
			{Path: bolttable.Member("old"), Revision: dropRevision},
			{Path: bolttable.Member("old"), Revision: dropRevision},
		}, []string{`"old"`, "repeated"}},
	} {
		wantMisuse(t, "Dropped "+c.name, defineDropped(t, c.drops...), append([]string{`"app.tasks"`}, c.names...)...)
	}
	_, err := bolttable.DefineTable(codecNamespace(t), 1, "tasks", bolttable.Uint64Key{},
		bolttable.JSON[int](bolttable.JSONOptions{Dropped: []bolttable.Dropped{{Path: bolttable.Member("x"), Revision: "+j1"}}}), bolttable.TableOptions{ID: "app.tasks"})
	wantMisuse(t, "Dropped under a number root", err, `"app.tasks"`, `"x"`)

	for _, c := range []struct {
		name  string
		drops []bolttable.Dropped
	}{
		{"an undeclared member", []bolttable.Dropped{{Path: bolttable.Member("old"), Revision: dropRevision}}},
		{"an undeclared member of a declared object", []bolttable.Dropped{{Path: bolttable.Member("meta").Member("old"), Revision: dropRevision}}},
		{"a nested drop under a drop (BFD-14)", []bolttable.Dropped{
			{Path: bolttable.Member("old").Member("token"), Revision: dropRevision},
			{Path: bolttable.Member("old"), Revision: dropRevision},
		}},
		{"a declared member under another revision", []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "q+j1"}}},
		{"one path under two revisions", []bolttable.Dropped{
			{Path: bolttable.Member("old"), Revision: dropRevision},
			{Path: bolttable.Member("old"), Revision: "q+j1"},
		}},
		{"an undeclared path under another revision", []bolttable.Dropped{{Path: bolttable.Member("gone").Member("x"), Revision: "q+j1"}}},
	} {
		if err := defineDropped(t, c.drops...); err != nil {
			t.Errorf("Dropped %s: %v, want it declared", c.name, err)
		}
	}
}
