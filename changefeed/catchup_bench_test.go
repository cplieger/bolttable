package changefeed

import (
	"fmt"
	"testing"

	"github.com/cplieger/bolttable"
)

// BenchmarkCatchUp reads a catch-up over a full retained log of 20,000
// changes to 5,000 distinct rows, the default subject cap.
func BenchmarkCatchUp(b *testing.B) {
	const changes, rows = 20000, 5000
	fx := newFixture(b, fixtureOptions{storeRetention: changes})
	batch(b, fx.store, changes, func(tx *bolttable.Tx, i int) error {
		return fx.runs.Put(tx, fmt.Appendf(nil, "run-%05d", i%rows), &row{Name: fmt.Sprintf("state %d", i)})
	})
	b.ReportAllocs()
	for b.Loop() {
		if a := fx.catchUp(b, viewAdmin, "store", 0, "runs"); a.full || len(a.upserts["runs"]) != rows {
			b.Fatalf("catch-up full %v with %d rows, want %d rows", a.full, len(a.upserts["runs"]), rows)
		}
	}
}
