package bolttable_test

import (
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// ownerBuild is one build of a schema with app.owners, an optional child
// table app.kids of Blobs and an optional cascade owns from app.owners into
// it.
type ownerBuild struct{ child, cascade bool }

// schema declares b, answering the child table when b has one.
func (b ownerBuild) schema(t *testing.T) (*bolttable.Schema, *bolttable.Table[[]byte, bolttable.Blob]) {
	t.Helper()
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	owners := mustTable(t, ns, 'o', "owners", bolttable.TableOptions{ID: "app.owners"})
	if !b.child {
		return s, nil
	}
	blobs, err := bolttable.DefineTable(ns, 'k', "kids", bolttable.BytesKey{}, blobCodec(t), bolttable.TableOptions{ID: "app.kids"})
	if err != nil {
		t.Fatal(err)
	}
	if b.cascade {
		_, err = bolttable.DefineCascadePrefix(owners, blobs, "owns", u64, bolttable.CascadeOptions[uint64, []byte, bolttable.Blob]{Revision: "a", OwnerKey: ownerOfBlob})
		mustCascade(t, err)
	}
	return s, blobs
}

func (b ownerBuild) create(t *testing.T) string {
	t.Helper()
	s, _ := b.schema(t)
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, bolttable.Options{Name: "app"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// refusesOn requires the open of path under b to be blocked for the cascade
// owns of app.owners, the directory byte-identical.
func (b ownerBuild) refusesOn(t *testing.T, path string) {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	s, _ := b.schema(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
	if db != nil {
		closeDB(t, db)
	}
	if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "app.owners") || !strings.Contains(err.Error(), `"owns"`) {
		t.Errorf("Open = %v, want ErrUpgradeBlocked naming the cascade owns of app.owners", err)
	}
	sameTree(t, dir, before)
}

func TestOwnerKeyCascadeRemovedRefusesOpen(t *testing.T) {
	path := (ownerBuild{child: true, cascade: true}).create(t)
	(ownerBuild{child: true}).refusesOn(t, path)
}

func TestBlobCascadeSurvivesFirstOpenRollback(t *testing.T) {
	a := ownerBuild{}
	path := a.create(t)
	b := ownerBuild{child: true, cascade: true}
	s, blobs := b.schema(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
	if err != nil {
		t.Fatal(err)
	}
	if err := update(t, db, func(tx *bolttable.Tx) error {
		return blobs.Put(tx, blobKey(1, "a"), &bolttable.Blob{Base: blobBase, Data: []byte("kept")})
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	a.refusesOn(t, path)
}

func TestBlobReferenceSurvivesRescan(t *testing.T) {
	t.Run("every item deleted and a reversed rescan", testBlobRescanKeepsReference)
	t.Run("a durable blob table owned from a clearable namespace", func(t *testing.T) {
		s := mustSchema(t, "app")
		scan := mustNamespace(t, s, "scan", bolttable.NamespaceOptions{ID: "scan", Clearable: true})
		keep := mustNamespace(t, s, "keep", bolttable.NamespaceOptions{ID: "keep"})
		items, err := bolttable.DefineTable(scan, 'i', "items", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "scan.items"})
		if err != nil {
			t.Fatal(err)
		}
		blobs, err := bolttable.DefineTable(keep, 'b', "blobs", bolttable.StringKey{}, blobCodec(t), bolttable.TableOptions{ID: "keep.blobs"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = bolttable.DefineCascadePrefix(items, blobs, "blobs", itemPrefix, itemOwns)
		if err == nil {
			_, err = bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), s, storeOptions(), nil)
		}
		if !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("a durable blob table owned from a clearable namespace = %v, want ErrMisuse at the seal", err)
		}
	})
}

// itemRef is a durable row that names an item by its natural key.
type itemRef struct {
	Item string `json:"item"`
}

// itemPrefix and itemOwns key an item's blob by the item's own key.
func itemPrefix(k string) []byte { return bolttable.StringKey{}.AppendKey(nil, k) }

var itemOwns = bolttable.CascadeOptions[string, string, bolttable.Blob]{Revision: "a", OwnerKey: func(k string) (string, bool, error) { return k, true, nil }}

// testBlobRescanKeepsReference deletes a clearable namespace's items and
// with them their OwnerKey blobs, rescans them in reversed order, and requires a
// durable namespace's reference to resolve to the same item and blob.
func testBlobRescanKeepsReference(t *testing.T) {
	s := mustSchema(t, "app")
	scan := mustNamespace(t, s, "scan", bolttable.NamespaceOptions{ID: "scan", Clearable: true})
	keep := mustNamespace(t, s, "keep", bolttable.NamespaceOptions{ID: "keep"})
	items, err := bolttable.DefineTable(scan, 'i', "items", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "scan.items"})
	if err != nil {
		t.Fatal(err)
	}
	blobs, err := bolttable.DefineTable(scan, 'b', "blobs", bolttable.StringKey{}, blobCodec(t), bolttable.TableOptions{ID: "scan.blobs"})
	if err != nil {
		t.Fatal(err)
	}
	refs, err := bolttable.DefineTable(keep, 'r', "refs", bolttable.StringKey{}, bolttable.JSON[itemRef](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "keep.refs"})
	if err != nil {
		t.Fatal(err)
	}
	notes, err := bolttable.DefineTable(scan, 'n', "notes", bolttable.StringKey{}, rowCodec(), bolttable.TableOptions{ID: "scan.notes"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bolttable.DefineCascadePrefix(items, blobs, "blobs", itemPrefix, itemOwns); err != nil {
		t.Fatal(err)
	}
	db, err := bolttable.Create(t.Context(), filepath.Join(t.TempDir(), "x.db"), s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	paths := []string{"docs/a.txt", "docs/b.txt", "docs/c.txt"}
	scanItems := func(order []string) error {
		return update(t, db, func(tx *bolttable.Tx) error {
			// An item holds its place in this scan; its blob holds its own
			// content, the same in every scan.
			for at, p := range order {
				if err := items.Put(tx, p, &row{N: at}); err != nil {
					return err
				}
				if err := blobs.Put(tx, p, &bolttable.Blob{Base: blobBase, Data: payload(uint64(slices.Index(paths, p)), 64)}); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := scanItems(paths); err != nil {
		t.Fatalf("the first scan: %v", err)
	}
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if err := notes.Put(tx, "kept", &row{N: 7}); err != nil {
			return err
		}
		return refs.Put(tx, "pinned", &itemRef{Item: "docs/a.txt"})
	}); err != nil {
		t.Fatal(err)
	}
	if err := update(t, db, func(tx *bolttable.Tx) error {
		// The items alone: their blobs go through the cascade.
		for _, p := range paths {
			if _, err := items.Delete(tx, p); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("the deletions: %v", err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		for _, p := range paths {
			if _, found, err := items.Get(r, p); err != nil || found {
				t.Errorf("item %s after the deletions = %v, %v, want gone", p, found, err)
			}
			if _, found, err := blobs.Get(r, p); err != nil || found {
				t.Errorf("blob %s after the deletions = %v, %v, want gone through the cascade", p, found, err)
			}
		}
		if n, found, err := notes.Get(r, "kept"); err != nil || !found || n.N != 7 {
			t.Errorf("the namespace's other table after the deletions = %+v, %v, %v, want its row kept", n, found, err)
		}
	})
	reversed := slices.Clone(paths)
	slices.Reverse(reversed)
	if err := scanItems(reversed); err != nil {
		t.Fatalf("the reversed rescan: %v", err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		ref, found, err := refs.Get(r, "pinned")
		if err != nil || !found || ref.Item != "docs/a.txt" {
			t.Fatalf("the durable reference = %+v, %v, %v, want docs/a.txt kept through the deletions", ref, found, err)
		}
		// docs/a.txt was first and is now last: the key still finds it.
		it, found, err := items.Get(r, ref.Item)
		if err != nil || !found || it.N != 2 {
			t.Errorf("the referenced item = %+v, %v, %v, want docs/a.txt at its new place 2", it, found, err)
		}
		b, found, err := blobs.Get(r, ref.Item)
		if err != nil || !found {
			t.Fatalf("the referenced item's blob = %v, %v", found, err)
		}
		wantBlob(t, "the referenced item's blob", b, blobBase, payload(0, 64))
	})
}
