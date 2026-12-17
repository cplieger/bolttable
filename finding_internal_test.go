package bolttable

import (
	"encoding/binary"
	"testing"
)

// A stored cascade's child that neither the file nor the build holds is a
// closure member with no namespace, named unnamed.
func TestClosureMemberHeldNowhere(t *testing.T) {
	c := newComparison(nil, &Schema{}, nil)
	ns := c.namespaceOf("app.gone")
	if got := c.s.render(new(tablePiece(ns, "app.gone"))); ns != "" || got != unnamed {
		t.Errorf("namespaceOf = %q, rendered %q; want \"\" and %q", ns, got, unnamed)
	}
}

// A member path prints through the reading build's descriptor: a name
// quoted where the build declares it, through a cycle too, and its
// fingerprint below a segment whose kind is not the build's there.
func TestMemberPathWalksTheBuild(t *testing.T) {
	var k fingerprintKey
	cycle := string(binary.AppendUvarint(nil, 1))
	build := newDescTree([]member{
		{path: Path{}, kind: kindObject},
		{path: Member("m"), kind: kindObject},
		{path: Member("m").Member("x"), kind: kindObject},
		{path: Member("m").Member("x").Member("y"), kind: "int"},
		{path: Member("l"), kind: kindArray},
		{path: Member("l").Elem(), kind: "int"},
		{path: Member("a"), kind: kindObject},
		{path: Member("a").with(segCycle, cycle)},
		{path: Member("n"), kind: "int"},
	})
	fp := func(name string) string { return k.of([]byte(name)) }
	for _, c := range []struct {
		name string
		path Path
		want string
	}{
		{"the root", Path{}, "(root)"},
		{"declared names", Member("m").Member("x").Member("y"), `"m"."x"."y"`},
		{"a name the build does not declare", Member("m").Member("q"), `"m".` + fp("q")},
		{"a stored map where the build has an object", Member("m").MapValue().Member("y"), `"m".{}.` + fp("y")},
		{"a stored object where the build has an array", Member("l").Member("y"), `"l".` + fp("y")},
		{"an element", Member("l").Elem(), `"l".[]`},
		{"an element where the build has an object", Member("m").Elem().Member("x"), `"m".[].` + fp("x")},
		{"a cycle", Member("a").Member("a").Member("n"), `"a"."a"."n"`},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := memberPath(keyedPath(c.path.segs, k.of), build, k.of); got != c.want {
				t.Errorf("memberPath = %s, want %s", got, c.want)
			}
		})
	}
	t.Run("two declared names of one fingerprint", func(t *testing.T) {
		same := func([]byte) string { return "0123456789abcdef" }
		if got := memberPath(keyedPath(Member("m").Member("x").segs, same), build, same); got != "0123456789abcdef.0123456789abcdef" {
			t.Errorf("memberPath = %s, want both fingerprints: siblings that share one bind neither", got)
		}
	})
}
