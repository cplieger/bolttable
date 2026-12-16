package bolttable

import "testing"

// A stored cascade's child that neither the file nor the build holds is a
// closure member with no namespace, named unnamed.
func TestClosureMemberHeldNowhere(t *testing.T) {
	c := newComparison(nil, &Schema{}, nil)
	ns := c.namespaceOf("app.gone", nil)
	if got := c.s.render(new(tablePiece(ns, "app.gone"))); ns != "" || got != unnamed {
		t.Errorf("namespaceOf = %q, rendered %q; want \"\" and %q", ns, got, unnamed)
	}
}

// Two declarations that print alike but stand for different identities,
// such as two stored member reservations folding to one build member,
// stay two findings.
func TestDeclaredPiecesKeepTheirIdentity(t *testing.T) {
	a := newFinding(FindingReserved, declaredPiece("member hold (reserved under revision a)", "hold", "a"))
	b := newFinding(FindingReserved, declaredPiece("member hold (reserved under revision a)", "Hold", "a"))
	if got := appendFinding(appendFinding(nil, a), b); len(got) != 2 {
		t.Errorf("appendFinding kept %d findings, want 2", len(got))
	}
}
