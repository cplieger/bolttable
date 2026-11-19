package settingstore

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/cplieger/bolttable"
)

// TestDeriveCatchesUpAfterCrash stops a process between a save's settings
// commit and its product commit, then starts a new one over the same files.
func TestDeriveCatchesUpAfterCrash(t *testing.T) {
	dir := t.TempDir()
	settings, data := filepath.Join(dir, "settings.db"), filepath.Join(dir, "data.db")
	c, p := deriveConfigAt(t, settings, data)
	answerAtOnce(c)
	s := openDerived(t, c, p)
	start := p.awaitRun(t)
	settle(t, s)
	before, entered := cancelGate(1)
	p.setBefore(before)
	if _, err := saveSection(t, s, "library", libraryBody(8080, 6)); err != nil {
		t.Fatal(err)
	}
	await(t, entered, "the save's run")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := errors.Join(c.live.Close(), p.live.Close(), s.Close(ctx)); err != nil {
		t.Fatal(err)
	}

	if rows := productFileRows(t, data); rows["tag"] != start.rev.String() || rows["ceiling"] != "4" {
		t.Fatalf("product rows at the restart = %v, want the start's state: the save's run never committed", rows)
	}

	c2, p2 := deriveConfigAt(t, settings, data)
	s2 := openDerived(t, c2, p2)
	got := p2.awaitRun(t)
	settle(t, s2)
	if got.err != nil || got.prev != nil || got.doc.Library.Ceiling != 6 {
		t.Errorf("catch-up = ceiling %d, %v, prev %v; want the saved 6 committed with no prev", got.doc.Library.Ceiling, got.err, got.prev != nil)
	}
	want := docTagOf(t, s2)
	if rows := p2.rowsOf(t); rows["tag"] != want.String() || rows["ceiling"] != "6" || rows["writes"] != "2" {
		t.Errorf("product rows = %v, want ceiling 6 recorded at %s by one more write", rows, want)
	}
	if n := p2.callCount(); n != 1 {
		t.Errorf("%d runs in the new process, want 1", n)
	}
	if s2.behind(want) {
		t.Error("behind(the recorded tag) = true after the catch-up")
	}
}

// productFileRows reads every row of the product file at path, which no
// handle holds.
func productFileRows(t *testing.T, path string) map[string]string {
	t.Helper()
	db, err := bolttable.OpenReadOnly(path, productSchema, bolttable.ReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rows := map[string]string{}
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return productRows.Scan(r, bolttable.Range{}, func(k string, v *[]byte) (bool, error) {
			rows[k] = string(*v)
			return true, nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	return rows
}
