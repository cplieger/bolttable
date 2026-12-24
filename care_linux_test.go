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
	"go.etcd.io/bbolt"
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

// numberOf changes the number table id gave out last, behind the library's
// back.
func numberOf(t *testing.T, path, ns, id string, change func(uint64) uint64) {
	t.Helper()
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		b := rowsOf(tx, ns, id)
		return b.SetSequence(change(b.Sequence()))
	})
}

// TestNextIDNeverMeetsARecord: the stored number has no checksum, so the
// highest record counts too.
func TestNextIDNeverMeetsARecord(t *testing.T) {
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 60, "x")
	closeDB(t, db)
	numberOf(t, k.path, "app", "app.rows", func(uint64) uint64 { return 8 })
	db = k.open("one")
	defer closeDB(t, db)
	noErr(t, db.Update(t.Context(), func(tx *bolttable.Tx) error {
		id, err := k.rows.NextID(tx)
		if id != 61 {
			t.Errorf("NextID = %d, want 61", id)
		}
		return err
	}))
}

// TestGoBackKeepsTheNumbers: a number given out since the update is not given
// out again by the older program, since something outside may be named by it.
func TestGoBackKeepsTheNumbers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	one := declareNotes[note1](t, path, "1", 1)
	one.open()
	one.add(one.notes, note1{"1"})
	one.close()
	two := withStep(t, path)
	two.open()
	two.add(two.notes, note1{"2"})
	two.add(two.notes, note1{"3"})
	two.close()
	bolttable.Must(bolttable.GoBack(t.Context(), path, nil))
	one.open()
	if id := one.add(one.notes, note1{"next"}); id != 4 {
		t.Errorf("the next number is %d, want 4", id)
	}
	one.close()
}

// withStep is the notes app in a second form with the same records.
func withStep(t *testing.T, path string) *noteApp[note1] {
	a := declareNotes[note1](t, path, "2", 2)
	same := func(k uint64, n *note1) (uint64, *note1, error) { return k, n, nil }
	noErr(t, bolttable.DefineStep(a.notes, 1, bolttable.Uint64Key{}, bolttable.JSON[note1](), same))
	noErr(t, bolttable.DefineStep(a.tabs, 1, bolttable.Uint64Key{}, bolttable.JSON[note1](), same))
	return a
}

// TestGoBackAfterARestoreAndUpdateInOne: a restore laid ready by the old
// program and applied by the new one replaces the old program's file, and that
// is the one to go back to.
func TestGoBackAfterARestoreAndUpdateInOne(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	one := declareNotes[note1](t, path, "1", 1)
	one.open()
	cp := filepath.Join(t.TempDir(), "copy.db")
	bolttable.Must(one.db.CopyTo(t.Context(), cp))
	one.add(one.notes, note1{"later"})
	bolttable.Must(one.db.PlaceRestore(t.Context(), cp))
	one.close()
	two := withStep(t, path)
	if r := two.open(); r.Restore == nil || r.Restore.State != bolttable.RestoreDone || two.count(two.notes) != 0 {
		t.Errorf("the start of the new program: %+v", r.Restore)
	}
	two.close()
	c := bolttable.Must(bolttable.GoBack(t.Context(), path, nil))
	one.open()
	if n := one.count(one.notes); n != 1 || c.Replaced {
		t.Errorf("gone back to %+v with %d notes, want the old program's last state", c, n)
	}
	one.close()
}

// TestDamagedNoteKeepsNobodyOut: what is known of the last restore is no
// reason for a store not to open.
func TestDamagedNoteKeepsNobodyOut(t *testing.T) {
	a := declareNotes[note1](t, filepath.Join(t.TempDir(), "app.db"), "1", 1)
	a.open()
	cp := filepath.Join(t.TempDir(), "copy.db")
	bolttable.Must(a.db.CopyTo(t.Context(), cp))
	a.add(a.notes, note1{"later"})
	for _, note := range []string{"", "{\"state\":\"wai", "\x00\x00"} {
		bolttable.Must(a.db.PlaceRestore(t.Context(), cp))
		a.close()
		private := filepath.Join(filepath.Dir(a.path), ".app.db.bolttable")
		noErr(t, os.WriteFile(filepath.Join(private, "restore.json"), []byte(note), 0o600))
		if r := a.open(); r.Restore == nil || r.Restore.State != bolttable.RestoreFailed || a.count(a.notes) != 1 {
			t.Errorf("a note of %q: %+v with %d notes, want the store as it was and the restore failed", note, r.Restore, a.count(a.notes))
		}
		if _, err := os.Stat(filepath.Join(private, "restore.db")); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the copy laid ready is still there: %v", err)
		}
	}
	a.close()
}

// TestEndFarAway: an end beyond what nanoseconds can count sorts last, and
// stops no other record from ending.
func TestEndFarAway(t *testing.T) {
	s := bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	rows := bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[sealedRow](), bolttable.TableOptions{ID: "app.rows"}))
	all := bolttable.Must(bolttable.DefineCounter(rows, "all", bolttable.CounterOptions{}, func(uint64, *sealedRow) (int64, error) { return 1, nil }))
	start := time.Unix(1_000_000, 0)
	noErr(t, bolttable.DefineEnd(rows, bolttable.EndOptions[uint64, sealedRow]{At: func(id uint64, _ *sealedRow) time.Time {
		return map[uint64]time.Time{1: time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC), 2: start, 3: time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC)}[id]
	}}))
	o := storeOptions()
	o.Now = func() time.Time { return start.Add(-time.Hour) }
	path := filepath.Join(t.TempDir(), "x.db")
	db := bolttable.Must(bolttable.Open(t.Context(), path, s, o))
	noErr(t, db.Update(t.Context(), func(tx *bolttable.Tx) error {
		return errors.Join(rows.Put(tx, 1, &sealedRow{"never"}), rows.Put(tx, 2, &sealedRow{"now"}), rows.Put(tx, 3, &sealedRow{"long ago"}))
	}))
	closeDB(t, db)
	o.Now = func() time.Time { return start.Add(time.Hour) }
	db = bolttable.Must(bolttable.Open(t.Context(), path, s, o))
	defer closeDB(t, db)
	noErr(t, db.RemoveEnded(t.Context()))
	view(t, db, func(r *bolttable.ReadTx) {
		_, found, err := rows.Get(r, 1)
		if n, cerr := all.Total(r); err != nil || cerr != nil || !found || n != 1 {
			t.Errorf("record 1 there: %v (%v), %d stored (%v); want it alone", found, err, n, cerr)
		}
	})
}

// TestLibraryRecordsHaveChecksums: a changed bit in what the file says about
// itself never passes for something else.
func TestLibraryRecordsHaveChecksums(t *testing.T) {
	k := newSealedStore(t)
	k.declare(2)
	closeDB(t, k.open("one"))
	whole := fileBytes(t, k.path)
	for from, to := range map[string]string{`"form":2`: `"form":1`, "one": "onf"} {
		b := bytes.ReplaceAll(whole, []byte(from), []byte(to))
		if bytes.Equal(b, whole) {
			t.Fatalf("the file does not hold %q", from)
		}
		noErr(t, os.WriteFile(k.path, b, 0o600))
		db, err := bolttable.Open(t.Context(), k.path, k.s, k.options("one"))
		closeIfOpen(t, db)
		if !errors.Is(err, bolttable.ErrCorrupt) {
			t.Errorf("%s as %s: %v, want ErrCorrupt", from, to, err)
		}
	}
}

// TestHollowStoreServesAsItIs: writing a store without its empty space is a
// favor, so a damaged record or a full disk does not turn it into a refusal.
func TestHollowStoreServesAsItIs(t *testing.T) {
	t.Cleanup(bolttable.SetHollowAt(4 << 20))
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 6000, strings.Repeat("x", 2000))
	k.put(db, 6001, 1, "tolerated-until-now")
	noErr(t, db.Update(t.Context(), func(tx *bolttable.Tx) error { _, err := k.rows.KeepNewest(tx, 10); return err }))
	closeDB(t, db)
	noErr(t, os.WriteFile(k.path, bytes.ReplaceAll(fileBytes(t, k.path), []byte("tolerated-until-now"), []byte("tolerated-until-noW")), 0o600))
	rec, logger := newRecorder()
	o := k.options("one")
	o.Logger = logger
	db, err := bolttable.Open(t.Context(), k.path, k.s, o)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	if lines := rec.all(); len(lines) != 1 || lines[0].Message != "bolttable.shrink.left" {
		t.Errorf("logged %v, want one bolttable.shrink.left line", lines)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if _, found, err := k.rows.Get(r, 6000); err != nil || !found {
			t.Errorf("a record beside the damaged one: %v, %v", found, err)
		}
	})
	k.put(db, 7000, 1, "and it can be written")
}

// TestDamagedMetaIsLogged: the engine falls back by one save when the newest
// meta page is damaged, which nobody would know.
func TestDamagedMetaIsLogged(t *testing.T) {
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 1, "x")
	closeDB(t, db)
	f, err := os.OpenFile(k.path, os.O_WRONLY, 0)
	noErr(t, err)
	_, err = f.WriteAt([]byte{0xff}, int64(os.Getpagesize())+16+40)
	noErr(t, errors.Join(err, f.Close()))
	rec, logger := newRecorder()
	o := k.options("one")
	o.Logger = logger
	db, err = bolttable.Open(t.Context(), k.path, k.s, o)
	noErr(t, err)
	closeDB(t, db)
	if lines := rec.all(); len(lines) != 1 || lines[0].Message != "bolttable.meta.damaged" {
		t.Errorf("logged %v, want one bolttable.meta.damaged line", lines)
	}
}
