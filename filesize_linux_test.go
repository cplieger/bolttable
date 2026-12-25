package bolttable_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// TestSmallStoresAreSmall: a store with next to nothing in it is little more
// than one growth step on the disk, also after an update, and a copy, small or
// large, holds not one page more than it uses.
func TestSmallStoresAreSmall(t *testing.T) {
	size := func(path string) int64 {
		t.Helper()
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return fi.Size()
	}
	for _, c := range []struct {
		name   string
		copied bool
		text   string
		most   int64 // of the copy
	}{
		{"a small one", false, "x", 200 << 10},
		{"a small one whose copy is written twice", true, "x", 200 << 10},
		{"a large one", false, strings.Repeat("some words ", 10_000), 12 << 20},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "app.db")
			a := declareNotes[note1](t, path, "1", 1)
			a.open()
			for range 90 {
				a.add(a.notes, note1{c.text})
			}
			a.close()
			a = withStep(t, path)
			if c.copied {
				a.o.Copied = a.o.Restored
			}
			a.open()
			cp := filepath.Join(t.TempDir(), "copy.db")
			bolttable.Must(a.db.CopyTo(t.Context(), cp))
			a.close()
			if n := size(path); c.text == "x" && n > 2<<20 {
				t.Errorf("the store is %d bytes, want at most 2 MB", n)
			}
			b := fileBytes(t, cp)
			used, err := bolttable.CheckPages(bytes.NewReader(b), int64(len(b)))
			if err != nil || int64(len(b)) > c.most || int64(len(b)) > int64(used+1)*int64(os.Getpagesize()) {
				t.Errorf("the copy is %d bytes with %d pages in use, %v; want no more than those and at most %d", len(b), used, err, c.most)
			}
		})
	}
}
