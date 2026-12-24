package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

type sealedRow struct {
	Secret string `json:"secret"`
}

// sealedStore is a store whose rows are sealed with a key of the file it is
// opened with.
type sealedStore struct {
	t     *testing.T
	path  string
	s     *bolttable.Schema
	rows  *bolttable.Table[uint64, sealedRow]
	holds map[string]bool // the numbers in the key file
}

func newSealedStore(t *testing.T) *sealedStore {
	k := &sealedStore{t: t, path: filepath.Join(t.TempDir(), "x.db"), holds: map[string]bool{"one": true}}
	k.declare(1)
	return k
}

func (k *sealedStore) declare(form int) {
	k.s = bolttable.Must(bolttable.NewSchema("app"))
	ns := bolttable.Must(k.s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	k.rows = bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[sealedRow](), bolttable.TableOptions{ID: "app.rows", Form: form}))
	if form == 2 {
		if err := bolttable.DefineStep(k.rows, 1, bolttable.Uint64Key{}, bolttable.JSON[sealedRow](), func(id uint64, r *sealedRow) (uint64, *sealedRow, error) { return id, r, nil }); err != nil {
			k.t.Fatal(err)
		}
	}
}

func (k *sealedStore) options(key string) bolttable.Options {
	o := storeOptions()
	o.Key = bolttable.Key{ID: key, Has: func(id string) bool { return k.holds[id] }}
	return o
}

func (k *sealedStore) open(key string) *bolttable.DB {
	k.t.Helper()
	db, err := bolttable.Open(k.t.Context(), k.path, k.s, k.options(key))
	if err != nil {
		k.t.Fatal(err)
	}
	return db
}

func (k *sealedStore) put(db *bolttable.DB, from, n int, text string) {
	k.t.Helper()
	if err := db.Update(k.t.Context(), func(tx *bolttable.Tx) error {
		for i := range n {
			if err := k.rows.Put(tx, uint64(from+i), &sealedRow{text}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		k.t.Fatal(err)
	}
}

func (k *sealedStore) reseal(_ context.Context, tx *bolttable.Tx) error {
	n := uint64(0)
	if err := k.rows.Scan(tx.Read(), bolttable.Range{}, func(uint64, *sealedRow) (bool, error) { n++; return true, nil }); err != nil {
		return err
	}
	for id := uint64(1); id <= n; id++ {
		if err := k.rows.Put(tx, id, &sealedRow{"sealed-with-two"}); err != nil {
			return err
		}
	}
	return nil
}

// TestRewriteForANewKey: after a new key no byte sealed with the old one is
// left beside the store, not in a free page, an older file or a copy that
// waits; a failure on the way leaves everything as it was.
func TestRewriteForANewKey(t *testing.T) {
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 200, "sealed-with-one")
	closeDB(t, db)
	k.declare(2)
	db = k.open("one") // an update, so an older file stays
	cp := filepath.Join(t.TempDir(), "copy.db")
	if _, err := db.CopyTo(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	if _, err := db.PlaceRestore(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	if err := bolttable.Rewrite(t.Context(), k.path, k.s, k.options("two"), k.reseal); !errors.Is(err, bolttable.ErrLocked) {
		t.Errorf("Rewrite of an open store = %v, want ErrLocked", err)
	}
	closeDB(t, db)
	k.holds["two"] = true
	before, refused := fileBytes(t, k.path), errors.New("one field cannot be opened")
	if err := bolttable.Rewrite(t.Context(), k.path, k.s, k.options("two"), func(context.Context, *bolttable.Tx) error { return refused }); !errors.Is(err, refused) {
		t.Errorf("Rewrite = %v, want the function's error", err)
	}
	if all, err := bolttable.Copies(k.path); err != nil || len(all) != 1 || !bytes.Equal(fileBytes(t, k.path), before) {
		t.Errorf("after a failed Rewrite: %d older files, %v, the store changed: %v", len(all), err, !bytes.Equal(fileBytes(t, k.path), before))
	}
	if err := bolttable.Rewrite(t.Context(), k.path, k.s, k.options("two"), k.reseal); err != nil {
		t.Fatal(err)
	}
	if err := filepath.WalkDir(filepath.Dir(k.path), func(path string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() && bytes.Contains(fileBytes(t, path), []byte("sealed-with-one")) {
			t.Errorf("%s still holds something sealed with the old key", path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	delete(k.holds, "one")
	db = k.open("two")
	defer func() { closeDB(t, db) }()
	if r, err := db.Report(t.Context()); err != nil || r.Restore != nil {
		t.Errorf("Report = %+v, %v; want the waiting copy taken back", r, err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if v, found, err := k.rows.Get(r, 200); err != nil || !found || v.Secret != "sealed-with-two" {
			t.Errorf("row 200 = %q, %v, %v", v.Secret, found, err)
		}
	})
}

// TestCopied: Options.Copied changes the copy and not the store, the copy
// belongs to no key and has no byte left of what the function replaced, and
// Restored seals it again under a key file that never knew the old one.
func TestCopied(t *testing.T) {
	k := newSealedStore(t)
	o := k.options("one")
	set := func(text string) func(context.Context, *bolttable.Tx) error {
		return func(_ context.Context, tx *bolttable.Tx) error {
			for id := uint64(1); id <= 200; id++ {
				if err := k.rows.Put(tx, id, &sealedRow{text}); err != nil {
					return err
				}
			}
			return nil
		}
	}
	refused := errors.New("the key file is gone")
	o.Copied = func(context.Context, *bolttable.Tx) error { return refused }
	db, err := bolttable.Open(t.Context(), k.path, k.s, o)
	if err != nil {
		t.Fatal(err)
	}
	k.put(db, 1, 200, "sealed-with-one")
	dir := t.TempDir()
	cp := filepath.Join(dir, "copy.db")
	if _, err := db.CopyTo(t.Context(), cp); !errors.Is(err, refused) {
		t.Errorf("CopyTo = %v, want the function's error", err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Errorf("a failed copy left %v, %v", left, err)
	}
	closeDB(t, db)

	o.Copied, o.Restored = set("readable"), set("sealed-with-two")
	if db, err = bolttable.Open(t.Context(), k.path, k.s, o); err != nil {
		t.Fatal(err)
	}
	c, err := db.CopyTo(t.Context(), cp)
	if err != nil || c.Damaged() != 0 {
		t.Fatalf("CopyTo = %+v, %v", c, err)
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 1 {
		t.Errorf("beside the copy: %v, %v", left, err)
	}
	if b := fileBytes(t, cp); bytes.Contains(b, []byte("sealed-with-one")) || !bytes.Contains(b, []byte("readable")) {
		t.Error("the copy holds something sealed, or not what Copied wrote")
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if v, _, err := k.rows.Get(r, 1); err != nil || v.Secret != "sealed-with-one" {
			t.Errorf("the store's row = %q, %v; want it unchanged", v.Secret, err)
		}
	})
	closeDB(t, db)

	k.holds = map[string]bool{"two": true}
	k.path = filepath.Join(t.TempDir(), "x.db")
	o.Key = k.options("two").Key
	if _, err := bolttable.Restore(t.Context(), k.path, cp, k.s, o); err != nil {
		t.Fatalf("Restore on a new machine = %v", err)
	}
	if bytes.Contains(fileBytes(t, k.path), []byte("readable")) {
		t.Error("the restored store still holds what lay open in the copy")
	}
	db = k.open("two")
	defer func() { closeDB(t, db) }()
	view(t, db, func(r *bolttable.ReadTx) {
		if v, _, err := k.rows.Get(r, 200); err != nil || v.Secret != "sealed-with-two" {
			t.Errorf("the restored row = %q, %v", v.Secret, err)
		}
	})
}

// TestWrongKey: a store, and a copy, of another key file are noticed at the
// start and not at the first field that cannot be read.
func TestWrongKey(t *testing.T) {
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 3, "x")
	cp := filepath.Join(t.TempDir(), "copy.db")
	if _, err := db.CopyTo(t.Context(), cp); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	k.holds = map[string]bool{"two": true}
	db, err := bolttable.Open(t.Context(), k.path, k.s, k.options("two"))
	closeIfOpen(t, db)
	if !errors.Is(err, bolttable.ErrWrongKey) || !strings.Contains(err.Error(), "key one") {
		t.Errorf("Open with another key = %v, want ErrWrongKey naming key one", err)
	}
	other := filepath.Join(t.TempDir(), "x.db")
	if _, err := bolttable.Restore(t.Context(), other, cp, k.s, k.options("two")); !errors.Is(err, bolttable.ErrWrongKey) {
		t.Errorf("Restore of a copy of another key = %v, want ErrWrongKey", err)
	}
	k.holds["one"] = true // while a key changes the file holds both
	closeDB(t, k.open("two"))
	k.holds = map[string]bool{"one": true}
	closeDB(t, k.open("one")) // the fields are still sealed with it
}

// TestHollowStoreShrinks: a store that is mostly empty pages is written anew
// at the start, without a second copy of it on the disk.
func TestHollowStoreShrinks(t *testing.T) {
	t.Cleanup(bolttable.SetHollowAt(4 << 20))
	k := newSealedStore(t)
	db := k.open("one")
	k.put(db, 1, 6000, strings.Repeat("x", 2000))
	closeDB(t, db)
	db = k.open("one")
	if r, err := db.Report(t.Context()); err != nil || r.Copy != "" {
		t.Errorf("a full store was written anew: %+v, %v", r, err)
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { _, err := k.rows.KeepNewest(tx, 10); return err }); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	was, err := os.Stat(k.path)
	if err != nil {
		t.Fatal(err)
	}
	db = k.open("one")
	defer func() { closeDB(t, db) }()
	now, err := os.Stat(k.path)
	if err != nil || os.SameFile(was, now) {
		t.Fatalf("the hollow store was not written anew (%v)", err)
	}
	if all, err := bolttable.Copies(k.path); err != nil || len(all) != 0 {
		t.Errorf("%d older files stay, %v", len(all), err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if _, found, err := k.rows.Get(r, 6000); err != nil || !found {
			t.Errorf("the newest row: %v, %v", found, err)
		}
	})
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		id, err := k.rows.NextID(tx)
		if id != 6001 {
			t.Errorf("the next number is %d, want 6001", id)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
