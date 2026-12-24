package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// The faults an outside reader found on 24 December 2026, each as the
// sequence that led to it.

// TestRestoreNeverFallsBackOntoTheReplacedFile: when the folder cannot be
// synced after the copy took the store's place, no DB is served over the file
// that lies among the older ones by then.
func TestRestoreNeverFallsBackOntoTheReplacedFile(t *testing.T) {
	a := declareNotes[note1](t, filepath.Join(t.TempDir(), "app.db"), "1", 1)
	a.open()
	a.add(a.notes, note1{"in the copy"})
	cp := filepath.Join(t.TempDir(), "copy.db")
	bolttable.Must(a.db.CopyTo(t.Context(), cp))
	a.add(a.notes, note1{"later"})
	bolttable.Must(a.db.PlaceRestore(t.Context(), cp))
	a.close()
	renamed := false
	bolttable.SetSwapHook(func(step string) error { renamed = renamed || step == "rename"; return nil })
	restore := bolttable.SetSyncDir(func(dir string) error {
		if renamed && dir == filepath.Dir(a.path) {
			renamed = false // once
			return syscall.EIO
		}
		return nil
	})
	db, err := bolttable.Open(t.Context(), a.path, a.s, a.o)
	bolttable.SetSwapHook(nil)
	restore()
	closeIfOpen(t, db)
	if err == nil {
		t.Fatal("the open serves the store although the new file's name is not durable")
	}
	if r := a.open(); r.Restore == nil || r.Restore.State != bolttable.RestoreDone || a.count(a.notes) != 1 {
		t.Errorf("the next start: %+v with %d notes, want the copy", r.Restore, a.count(a.notes))
	}
	a.close()
}

// TestPlacedCopyIsTheOneNoted: a kill between the two files of a second
// PlaceRestore leaves nothing laid ready, never the second copy under the
// first one's name.
func TestPlacedCopyIsTheOneNoted(t *testing.T) {
	a := declareNotes[note1](t, filepath.Join(t.TempDir(), "app.db"), "1", 1)
	a.open()
	one, two := filepath.Join(t.TempDir(), "one.db"), filepath.Join(t.TempDir(), "two.db")
	bolttable.Must(a.db.CopyTo(t.Context(), one))
	a.add(a.notes, note1{"in the second copy"})
	bolttable.Must(a.db.CopyTo(t.Context(), two))
	a.add(a.notes, note1{"later"})
	bolttable.Must(a.db.PlaceRestore(t.Context(), one))
	private := filepath.Join(filepath.Dir(a.path), ".app.db.bolttable")
	killed := errors.New("a kill")
	restore := bolttable.SetSyncDir(func(string) error { // the note goes first, and the kill comes right after
		if _, err := os.Stat(filepath.Join(private, "restore.json")); errors.Is(err, fs.ErrNotExist) {
			return killed
		}
		return nil
	})
	_, err := a.db.PlaceRestore(t.Context(), two)
	restore()
	if !errors.Is(err, killed) {
		t.Fatalf("PlaceRestore = %v, want it ended after the first note went", err)
	}
	a.close()
	if r := a.open(); r.Restore != nil || a.count(a.notes) != 2 {
		t.Errorf("the next start: %+v with %d notes, want the store as it was", r.Restore, a.count(a.notes))
	}
	a.close()
}

// TestRewriteFailsWhole: a Rewrite that ends at any step of its files leaves
// the old key's store or, at the very last, the new one's; the program that
// has both keys opens it either way, and before the swap the old one does.
func TestRewriteFailsWhole(t *testing.T) {
	defer bolttable.SetSwapHook(nil)
	defer bolttable.SetCopyCommitHook(nil)()
	for n := 1; ; n++ {
		k := newSealedStore(t)
		db := k.open("one")
		k.put(db, 1, 50, "sealed-with-one")
		closeDB(t, db)
		k.holds["two"] = true
		before, ended, step := fileBytes(t, k.path), errors.New("ended"), 0
		restore := bolttable.SetCopyCommitHook(func(int) error {
			if step++; step == n {
				return ended
			}
			return nil
		})
		err := bolttable.Rewrite(t.Context(), k.path, k.s, k.options("two"), k.reseal)
		restore()
		if err == nil {
			if n < 3 {
				t.Errorf("the hook ran %d times, want both second files met", n-1)
			}
			return
		}
		if !errors.Is(err, ended) || !bytes.Equal(fileBytes(t, k.path), before) {
			t.Errorf("ended at save %d: %v, the store unchanged: %v", n, err, bytes.Equal(fileBytes(t, k.path), before))
		}
		delete(k.holds, "two")
		closeDB(t, k.open("one"))
	}
}

// TestCopyBesideAStoreOfThatName: no name a copy uses on the way belongs to
// somebody else, and two copies to one path never mix.
func TestCopyBesideAStoreOfThatName(t *testing.T) {
	a := declareNotes[note1](t, filepath.Join(t.TempDir(), "app.db.part"), "1", 1)
	a.open()
	a.add(a.notes, note1{"x"})
	to := strings.TrimSuffix(a.path, ".part")
	var wg sync.WaitGroup
	var mu sync.Mutex
	made := 0
	for range 4 {
		wg.Go(func() {
			_, err := a.db.CopyTo(t.Context(), to)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				made++
			} else if !errors.Is(err, fs.ErrExist) {
				t.Errorf("CopyTo = %v, want one copy and three refusals", err)
			}
		})
	}
	wg.Wait()
	if c, err := bolttable.Look(t.Context(), to); err != nil || made != 1 || c.Tables[0].Records != 1 {
		t.Errorf("%d copies, %+v, %v; want one whole copy", made, c, err)
	}
	a.close()
	if r := a.open(); r.New || a.count(a.notes) != 1 {
		t.Errorf("the store beside it: new %v, %d notes", r.New, a.count(a.notes))
	}
	a.close()
}

// TestGoBackAfterAKilledUpdate: an update that a kill ended before its rename
// has linked the live file among the older ones; going back passes it over.
func TestGoBackAfterAKilledUpdate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	one := declareNotes[note1](t, path, "1", 1)
	one.open()
	one.add(one.notes, note1{"of the first program"})
	one.close()
	two := declareNotes[note1](t, path, "2", 2)
	noErr(t, bolttable.DefineStep(two.notes, 1, bolttable.Uint64Key{}, bolttable.JSON[note1](), func(k uint64, n *note1) (uint64, *note1, error) { return k, n, nil }))
	noErr(t, bolttable.DefineStep(two.tabs, 1, bolttable.Uint64Key{}, bolttable.JSON[note1](), func(k uint64, n *note1) (uint64, *note1, error) { return k, n, nil }))
	two.open()
	two.close()
	noErr(t, os.Link(path, filepath.Join(copiesOf(path), "old-2"))) // the update to a third form, killed here
	if _, err := bolttable.GoBack(t.Context(), path, nil); err != nil {
		t.Fatal(err)
	}
	one.open()
	if n := one.count(one.notes); n != 1 {
		t.Errorf("%d notes after going back, want 1", n)
	}
	one.close()
}

// TestFileFunctionsHaveTheStoresClock: a function that runs in a file of the
// library's sees the records the store's own readers see.
func TestFileFunctionsHaveTheStoresClock(t *testing.T) {
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	rows := bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[sealedRow](), bolttable.TableOptions{ID: "app.rows"}))
	start := time.Unix(1_000_000, 0)
	noErr(t, bolttable.DefineEnd(rows, bolttable.EndOptions[uint64, sealedRow]{At: func(uint64, *sealedRow) time.Time { return start.Add(time.Hour) }}))
	saw := map[string]bool{}
	look := func(what string) func(context.Context, *bolttable.Tx) error {
		return func(_ context.Context, tx *bolttable.Tx) error {
			_, found, err := rows.Get(tx.Read(), 1)
			saw[what] = found
			return err
		}
	}
	o := storeOptions()
	o.Now, o.Copied, o.Restored = func() time.Time { return start }, look("Copied"), look("Restored")
	path, cp := filepath.Join(t.TempDir(), "x.db"), filepath.Join(t.TempDir(), "copy.db")
	db := bolttable.Must(bolttable.Open(t.Context(), path, s, o))
	noErr(t, db.Update(t.Context(), func(tx *bolttable.Tx) error { return rows.Put(tx, 1, &sealedRow{"x"}) }))
	bolttable.Must(db.CopyTo(t.Context(), cp))
	closeDB(t, db)
	bolttable.Must(bolttable.Restore(t.Context(), path, cp, s, o))
	noErr(t, bolttable.Rewrite(t.Context(), path, s, o, look("Rewrite")))
	if fmt.Sprint(saw) != "map[Copied:true Restored:true Rewrite:true]" {
		t.Errorf("the functions saw the record: %v, want all three to", saw)
	}
}

// TestPageThatListsLessThanItHolds: a changed element count is a damaged
// page, never a table without its records.
func TestPageThatListsLessThanItHolds(t *testing.T) {
	for _, c := range []struct {
		name string
		make func(count uint16) *craft
		have uint16
	}{
		{"a page", func(n uint16) *craft {
			c := baseCraft()
			c.leaf(3, 0, elem{key: []byte("a"), value: []byte("v")}, elem{key: []byte("b"), value: []byte("v")})
			le.PutUint16(c.pages[3][10:], n)
			return c
		}, 2},
		{"an inline page", func(n uint16) *craft {
			c := baseCraft()
			v := bucketValue(0, elem{key: []byte("k"), value: []byte("v")})
			le.PutUint16(v[16+10:], n)
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: v})
			return c
		}, 1},
	} {
		for n := range c.have + 2 {
			err := checkFile(t, c.make(n).bytes())
			if n == c.have && err != nil || n != c.have && !errors.Is(err, bolttable.ErrInvalidFile) {
				t.Errorf("%s of %d elements that lists %d: %v", c.name, c.have, n, err)
			}
		}
	}
}
