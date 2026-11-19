package changefeed

import (
	"net/http"
	"strings"
	"testing"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/go/sse/v2"
)

func cursor(t *testing.T, id string) sse.Cursor {
	t.Helper()
	c, err := sse.ParseCursor(id)
	if err != nil {
		t.Fatalf("frame id %q: %v", id, err)
	}
	return c
}

func TestRawIdsAndHelloCountOnlyTheView(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	read := fx.connect(t, viewRead, "")
	admin := fx.connect(t, viewAdmin, "")
	if read.hello.Epoch == admin.hello.Epoch {
		t.Errorf("read and admin hubs share the epoch %s", read.hello.Epoch)
	}
	for _, k := range []string{"b1", "b2", "b3"} {
		update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.budgets, k) })
	}
	update(t, fx.store, func(tx *bolttable.Tx) error { tx.Mark("alert"); return nil })
	fx.feed.Bump("live", "queue")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })

	// Each hub's first frames are the opens' listening frames, one per
	// source of its view: the store for read; the store and the settings
	// for admin.
	const readOpens, adminOpens = 1, 2
	if read.hello.Head != readOpens || admin.hello.Head != adminOpens {
		t.Errorf("hello heads read %d admin %d, want %d and %d", read.hello.Head, admin.hello.Head, readOpens, adminOpens)
	}
	f := read.next(t)
	if c := cursor(t, f.ID); c.Epoch != read.hello.Epoch || c.Offset != readOpens+1 {
		t.Errorf("read stream's first id %s, want offset %d of its hub %s", f.ID, readOpens+1, read.hello.Epoch)
	}
	if got := changed(t, f); got.Rev != 1 {
		t.Errorf("read stream's first frame at rev %d, want 1", got.Rev)
	}
	for i := range uint64(6) {
		if c := cursor(t, admin.next(t).ID); c.Offset != adminOpens+i+1 {
			t.Errorf("admin frame %d at offset %d, want %d", i, c.Offset, adminOpens+i+1)
		}
	}
	for _, c := range []struct {
		name        string
		view        int
		floor, head uint64
	}{
		{"read", viewRead, 1, readOpens + 1},
		{"admin", viewAdmin, 1, adminOpens + 6},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := fx.connect(t, c.view, "").hello
			if h.Floor != c.floor || h.Head != c.head {
				t.Errorf("fresh hello floor %d head %d, want %d and %d", h.Floor, h.Head, c.floor, c.head)
			}
		})
	}
}

func TestStreamWithNoViewIsInternalError(t *testing.T) {
	for _, c := range []struct {
		name, view, log string
	}{
		{"a shape no view holds", "", "test-unplaced"},
		{"an index outside the views", "7", "view 7 of 2"},
	} {
		t.Run(c.name, func(t *testing.T) {
			fx := newFixture(t, fixtureOptions{})
			h := http.Header{}
			if c.view != "" {
				h.Set(viewHeader, c.view)
			}
			a := fx.refused(t, h)
			if a.status != http.StatusInternalServerError || a.body != "internal_error\n" || strings.HasPrefix(a.contentType, "text/event-stream") {
				t.Errorf("stream request: %d %q %s, want 500 internal_error and no stream", a.status, a.body, a.contentType)
			}
			if n := fx.logs.count("level=ERROR", c.log); n != 1 {
				t.Errorf("ERROR lines naming %q = %d, want 1; log:\n%s", c.log, n, fx.logs)
			}
		})
	}
}

func TestViewChangeAnswersEpochChanged(t *testing.T) {
	fx := newFixture(t, fixtureOptions{storeRetention: 100})
	read := fx.connect(t, viewRead, "")
	update(t, fx.store, func(tx *bolttable.Tx) error { return put(tx, fx.runs, "r1") })
	id := read.next(t).ID

	if h := fx.connect(t, viewRead, id).hello; h.Verdict != sse.VerdictResumed || !h.Resumed {
		t.Errorf("same view resuming: verdict %s resumed %v, want resumed", h.Verdict, h.Resumed)
	}
	if h := fx.connect(t, viewAdmin, id).hello; h.Verdict != sse.VerdictEpochChanged || h.Resumed {
		t.Errorf("another view presenting the cursor: verdict %s resumed %v, want epoch_changed", h.Verdict, h.Resumed)
	}
}
