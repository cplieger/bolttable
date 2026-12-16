package bolttable

import "testing"

// A stored cascade's child that neither the file nor the build holds is a
// closure member with no namespace, named unnamed.
func TestClosureMemberHeldNowhere(t *testing.T) {
	c := newComparison(nil, &Schema{}, nil)
	ns := c.namespaceOf("app.gone")
	if got := c.s.render(new(tablePiece(ns, "app.gone"))); ns != "" || got != unnamed {
		t.Errorf("namespaceOf = %q, rendered %q; want \"\" and %q", ns, got, unnamed)
	}
}
