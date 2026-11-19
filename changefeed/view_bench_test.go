package changefeed

import (
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/cplieger/bolttable"
)

// BenchmarkViewsHeap reports the live heap of a feed of 64 views, each a
// distinct kind set of one source, once every view's map holds a
// 20,000-entry retention, with every hub at sse's default replay.
func BenchmarkViewsHeap(b *testing.B) {
	const views, kinds, retention = 64, 7, 20000
	schema := bolttable.NewSchema("store")
	var ks []Kind
	var marks []string
	for i := range kinds {
		ks = append(ks, Signal(fmt.Sprintf("k%d", i)).WithMarks(fmt.Sprintf("m%d", i)))
		marks = append(marks, fmt.Sprintf("m%d", i))
	}
	specs := make([]viewSpec, views)
	for i := range specs {
		for k := range kinds {
			if (i+1)&(1<<k) != 0 {
				specs[i].kinds = append(specs[i].kinds, fmt.Sprintf("k%d", k))
			}
		}
	}
	db, err := bolttable.Open(filepath.Join(b.TempDir(), "store.bolt"), schema, bolttable.Options{Retention: retention})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })

	var heap uint64
	for b.Loop() {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		f, err := newTestFeed(engineConfig{
			sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: ks})},
			views:   specs,
			logger:  slog.New(slog.DiscardHandler),
		})
		if err != nil {
			b.Fatal(err)
		}
		commit := f.OnCommit("store")
		if err := f.open(f.byName["store"], db); err != nil {
			b.Fatal(err)
		}
		for rev := range uint64(retention + 1) {
			commit(bolttable.Change{Marks: marks, Rev: rev + 1})
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		if after.HeapAlloc < before.HeapAlloc {
			b.Fatalf("live heap fell from %d to %d bytes while the feed was held", before.HeapAlloc, after.HeapAlloc)
		}
		heap = after.HeapAlloc - before.HeapAlloc
		runtime.KeepAlive(f)
		shutdown(b, f)
	}
	b.ReportMetric(float64(heap)/(1<<20), "MiB/feed")
	b.ReportMetric(float64(heap)/views, "B/view")
}
