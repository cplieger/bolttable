package bolttable_test

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// ownerBuild is one build of a schema with app.owners, an optional child
// table app.kids (JSON values, or Blobs when blobs is set) and an optional
// cascade owns from app.owners into it.
type ownerBuild struct {
	removals []bolttable.Removal
	owner    byte   // 0 none, 'r' Owner, 'k' OwnerKey
	revision string // the cascade's; empty declares no cascade
	child    bool
	blobs    bool
}

// schema declares b, answering the child table when it holds blobs.
func (b ownerBuild) schema(t *testing.T) (*bolttable.Schema, *bolttable.Table[[]byte, bolttable.Blob]) {
	t.Helper()
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	owners := mustTable(t, ns, 'o', "owners", bolttable.TableOptions{ID: "app.owners"})
	for _, r := range b.removals {
		if err := owners.Remove(r); err != nil {
			t.Fatal(err)
		}
	}
	if !b.child {
		return s, nil
	}
	if b.blobs {
		blobs, err := bolttable.DefineTable(ns, 'k', "kids", bolttable.BytesKey{}, blobCodec(t), bolttable.TableOptions{ID: "app.kids"})
		if err != nil {
			t.Fatal(err)
		}
		if b.revision != "" {
			_, err = bolttable.DefineCascadePrefix(owners, blobs, "owns", u64, bolttable.CascadeOptions[uint64, []byte, bolttable.Blob]{Revision: b.revision, OwnerKey: ownerOfBlob})
			mustCascade(t, err)
		}
		return s, blobs
	}
	kids, err := bolttable.DefineTable(ns, 'k', "kids", bolttable.BytesKey{}, rowCodec(), bolttable.TableOptions{ID: "app.kids"})
	if err != nil {
		t.Fatal(err)
	}
	if b.revision == "" {
		return s, nil
	}
	o := bolttable.CascadeOptions[uint64, []byte, row]{Revision: b.revision}
	switch b.owner {
	case 'r':
		o.Owner = func(k []byte, _ *row) (uint64, bool, error) { return ownerOfBlob(k) }
	case 'k':
		o.OwnerKey = ownerOfBlob
	}
	_, err = bolttable.DefineCascadePrefix(owners, kids, "owns", u64, o)
	mustCascade(t, err)
	return s, nil
}

func (b ownerBuild) open(t *testing.T, path, build string) (*bolttable.DB, error) {
	t.Helper()
	s, _ := b.schema(t)
	return bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", Build: build})
}

func (b ownerBuild) opens(t *testing.T, path, build string) {
	t.Helper()
	db, err := b.open(t, path, build)
	if err != nil {
		t.Fatalf("Open under build %s: %v", build, err)
	}
	closeDB(t, db)
}

func (b ownerBuild) create(t *testing.T) string {
	t.Helper()
	s, _ := b.schema(t)
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, bolttable.Options{Name: "app", Build: "build-a"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// refusesOn requires the open of path under b to answer a *ContractError
// with a constraint finding for cascade owns at each of tables, in any
// order, the directory byte-identical.
func (b ownerBuild) refusesOn(t *testing.T, path string, tables ...string) {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	db, err := b.open(t, path, "build-c")
	if db != nil {
		closeDB(t, db)
	}
	ce, ok := errors.AsType[*bolttable.ContractError](err)
	if !ok {
		t.Fatalf("Open = %v, want a *ContractError", err)
	}
	var got []string
	for _, d := range ce.Differences {
		for _, f := range d.Findings {
			if f.Reason == bolttable.FindingConstraint {
				got = append(got, d.Table)
			}
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, slices.Sorted(slices.Values(tables))) {
		t.Errorf("constraint findings at %q, want at %q (%+v)", got, tables, ce.Differences)
	}
	sameTree(t, dir, before)
}

func TestOwnerKindSwitchRefusesOpen(t *testing.T) {
	stored := ownerBuild{child: true, owner: 'r', revision: "a"}
	path := stored.create(t)
	switched := ownerBuild{child: true, owner: 'k', revision: "a"}
	switched.refusesOn(t, path, "app.owners", "app.kids")
	tombstoned := ownerBuild{child: true, owner: 'k', revision: "b", removals: []bolttable.Removal{{Kind: bolttable.RemoveCascade, Name: "owns", Revision: "a"}}}
	tombstoned.opens(t, path, "build-b")
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	tombstoned.opens(t, path, "build-c")
	sameTree(t, dir, before)
	(ownerBuild{child: true, owner: 'r', revision: "a"}).refusesOn(t, path, "app.owners", "app.kids")
}

func TestOwnerKeyCascadeRemovedRefusesOpen(t *testing.T) {
	path := (ownerBuild{child: true, blobs: true, revision: "a"}).create(t)
	(ownerBuild{child: true, blobs: true}).refusesOn(t, path, "app.owners", "app.kids")
}

func TestBlobCascadeSurvivesFirstOpenRollback(t *testing.T) {
	a := ownerBuild{}
	path := a.create(t)
	b := ownerBuild{child: true, blobs: true, revision: "a"}
	s, blobs := b.schema(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", Build: "build-b"})
	if err != nil {
		t.Fatal(err)
	}
	if err := update(t, db, func(tx *bolttable.Tx) error {
		return blobs.Put(tx, blobKey(1, "a"), &bolttable.Blob{Base: blobBase, Data: []byte("kept")})
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	a.refusesOn(t, path, "app.owners")
}

func TestBlobReferenceSurvivesRescan(t *testing.T) {
	t.Run("a clear and a reversed rescan", testBlobRescanKeepsReference)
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
func itemPrefix(k string) []byte { return []byte(k) }

var itemOwns = bolttable.CascadeOptions[string, string, bolttable.Blob]{Revision: "a", OwnerKey: func(k string) (string, bool, error) { return k, true, nil }}

// testBlobRescanKeepsReference clears a clearable namespace's items and
// their OwnerKey blobs, rescans them in reversed order, and requires a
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
	t.Cleanup(func() { _ = db.Close(closeContext(t)) })
	paths := []string{"docs/a.txt", "docs/b.txt", "docs/c.txt"}
	scanItems := func(order []string) error {
		return update(t, db, func(tx *bolttable.Tx) error {
			if err := bind(tx, blobBase); err != nil {
				return err
			}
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
		if err := bind(tx, blobBase); err != nil {
			return err
		}
		// The items alone: their blobs go through the cascade.
		if err := tx.Clear(items); err != nil {
			return err
		}
		return ackAll(tx)
	}); err != nil {
		t.Fatalf("the clear: %v", err)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		for _, p := range paths {
			if _, found, err := items.Get(r, p); err != nil || found {
				t.Errorf("item %s after the clear = %v, %v, want gone", p, found, err)
			}
			if _, found, err := blobs.Get(r, p); err != nil || found {
				t.Errorf("blob %s after the clear = %v, %v, want gone through the cascade", p, found, err)
			}
		}
		if n, found, err := notes.Get(r, "kept"); err != nil || !found || n.N != 7 {
			t.Errorf("the namespace's other table after the clear = %+v, %v, %v, want its row kept", n, found, err)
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
			t.Fatalf("the durable reference = %+v, %v, %v, want docs/a.txt kept through the clear", ref, found, err)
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
