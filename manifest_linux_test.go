package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

func init() {
	layoutMarkerArms = append(layoutMarkerArms,
		layoutMarkerArm{"a newer file refuses every open", layoutNewerArm},
		layoutMarkerArm{"an earlier file is format", layoutEarlierArm},
		layoutMarkerArm{"a page cycle refuses a read-only open", func(t *testing.T) {
			c := baseCraft()
			c.branch(3, child{key: []byte("a"), page: 3})
			readOnlyRefused(t, c.bytes(), "page reached twice")
		}},
		layoutMarkerArm{"an element past its page refuses a read-only open", func(t *testing.T) {
			c := baseCraft()
			c.leaf(3, 0, elem{key: []byte("k"), value: []byte("v")})
			le.PutUint32(c.pages[3][16+4:], craftPageSize)
			readOnlyRefused(t, c.bytes(), "element past its page")
		}},
	)
	declarationsAgreeArms = append(declarationsAgreeArms, func(t *testing.T, s *bolttable.Schema, want []bolttable.DeclarationDigest) {
		path := filepath.Join(t.TempDir(), "x.db")
		db, err := bolttable.Create(t.Context(), path, s, storeOptions(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer closeDB(t, db)
		err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
			got, err := r.Declarations()
			if err == nil && !slices.Equal(got, want) {
				t.Errorf("ReadTx.Declarations = %+v, want %+v", got, want)
			}
			return err
		})
		if err != nil {
			t.Error(err)
		}
	})
}

// readOnlyRefused requires OpenReadOnly of the file b to answer
// ErrInvalidFile naming check within 5 s, with the file unchanged.
func readOnlyRefused(t *testing.T, b []byte, check string) {
	t.Helper()
	path := writeCraft(t, b)
	done := make(chan error, 1)
	go func() {
		db, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if db != nil {
			_ = db.Close(closeContext(t))
		}
		done <- err
	}()
	select {
	case err := <-done:
		refusedNaming(t, err, check)
	case <-time.After(5 * time.Second):
		t.Fatal("OpenReadOnly did not answer within 5 s")
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, b) {
		t.Errorf("the file changed (%v)", err)
	}
}

// createAtLayout creates a store while the build serves layout.
func createAtLayout(t *testing.T, layout uint32) string {
	t.Helper()
	restore := bolttable.SetServedLayout(layout)
	defer restore()
	return newStore(t)
}

// opensAt runs Open and OpenReadOnly of path while the build serves layout
// and requires each answer to match want, the directory unchanged.
func opensAt(t *testing.T, path string, layout uint32, check func(t *testing.T, err error)) {
	t.Helper()
	restore := bolttable.SetServedLayout(layout)
	defer restore()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	for _, e := range openSteps {
		if e.exists {
			check(t, e.open(t, path))
		}
	}
	sameTree(t, dir, before)
}

func layoutNewerArm(t *testing.T) {
	served := bolttable.ServedLayout
	path := createAtLayout(t, served+1)
	opensAt(t, path, served, func(t *testing.T, err error) {
		le, ok := errors.AsType[*bolttable.LayoutError](err)
		if !ok || le.Stored != served+1 || le.Served != served {
			t.Errorf("err = %v, want *LayoutError{Stored: %d, Served: %d}", err, served+1, served)
		}
	})
	restore := bolttable.SetServedLayout(served + 1)
	defer restore()
	closeDB(t, openStore(t, path))
	if got := storedLayout(t, path); got != served+1 {
		t.Errorf("the layout record holds %d, want %d", got, served+1)
	}
}

func layoutEarlierArm(t *testing.T) {
	served := bolttable.ServedLayout
	path := newStore(t)
	opensAt(t, path, served+1, func(t *testing.T, err error) {
		if !errors.Is(err, bolttable.ErrFormat) {
			t.Errorf("err = %v, want ErrFormat", err)
		}
	})
	if got := storedLayout(t, path); got != served {
		t.Errorf("the layout record holds %d, want %d", got, served)
	}
	// A file of layout 2, as the earlier development tags wrote, through
	// this build as it is.
	path = createAtLayout(t, 2)
	opensAt(t, path, served, func(t *testing.T, err error) {
		if !errors.Is(err, bolttable.ErrFormat) {
			t.Errorf("err = %v, want ErrFormat", err)
		}
	})
	if got := storedLayout(t, path); got != 2 {
		t.Errorf("the layout record holds %d, want 2", got)
	}
}

func storedLayout(t *testing.T, path string) uint32 {
	t.Helper()
	var v []byte
	readEngine(t, path, func(tx *bbolt.Tx) error {
		v = slices.Clone(tx.Bucket(bolttable.LibraryBucket).Get(bolttable.LayoutKeyName))
		return nil
	})
	if len(v) != 4 {
		t.Fatalf("the layout record holds %x", v)
	}
	return binary.BigEndian.Uint32(v)
}

func TestManifestRecordsEveryIdentity(t *testing.T) {
	s := storeSchema(t)
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	readEngine(t, path, func(tx *bbolt.Tx) error {
		lib := tx.Bucket(bolttable.LibraryBucket)
		for _, c := range []struct {
			key  string
			want []byte
		}{
			{"layout", []byte{0, 0, 0, 3}},
			{"schema", []byte("app")},
			{"generation", binary.BigEndian.AppendUint64(nil, 1)},
		} {
			if got := lib.Get([]byte(c.key)); !bytes.Equal(got, c.want) {
				t.Errorf("library record %s holds %q, want %q", c.key, got, c.want)
			}
		}
		if v := lib.Get([]byte("build")); v != nil {
			t.Errorf("Create wrote a build record %q", v)
		}
		if k := lib.Get(bolttable.FingerprintKeyName); len(k) != 32 {
			t.Errorf("the fingerprint key holds %d bytes, want 32", len(k))
		}
		manifests := lib.Bucket([]byte("manifest"))
		if manifests == nil {
			t.Fatal("no manifest bucket")
		}
		for _, c := range []struct{ ns, table string }{{"app", "app.users"}, {"cache", "cache.pages"}} {
			want := bolttable.EncodeManifest(s, c.ns, map[string]uint64{c.table: 1})
			if got := manifests.Get([]byte(c.ns)); !bytes.Equal(got, want) {
				t.Errorf("manifest/%s = %x, want %x", c.ns, got, want)
			}
			nsb := tx.Bucket([]byte(c.ns))
			if nsb == nil || nsb.Bucket([]byte(c.table)) == nil || nsb.Bucket([]byte(c.table)).Bucket([]byte("r")) == nil {
				t.Errorf("namespace %s has no bucket for table %s and its rows", c.ns, c.table)
			}
		}
		return nil
	})
}

func TestManifestBucketCrossCheck(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(tx *bbolt.Tx) error
	}{
		{"manifest deleted", func(tx *bbolt.Tx) error {
			return tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest")).Delete([]byte("app"))
		}},
		{"namespace bucket deleted", func(tx *bbolt.Tx) error { return tx.DeleteBucket([]byte("app")) }},
		{"a table bucket the manifest does not record", func(tx *bbolt.Tx) error {
			_, err := tx.Bucket([]byte("app")).CreateBucket([]byte("app.stray"))
			return err
		}},
		{"a recorded table's bucket deleted", func(tx *bbolt.Tx) error {
			return tx.Bucket([]byte("app")).DeleteBucket([]byte("app.users"))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := newStore(t)
			writeEngine(t, path, c.change)
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range openSteps {
				if !e.exists {
					continue
				}
				err := e.open(t, path)
				ce, ok := errors.AsType[*bolttable.CorruptError](err)
				if !ok || ce.What != bolttable.CorruptManifest || ce.Namespace != "app" {
					t.Errorf("%s = %v, want CorruptManifest naming app", e.name, err)
				}
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, b) {
				t.Errorf("the file changed (%v)", err)
			}
		})
	}
}

func TestV1FileIsFormat(t *testing.T) {
	fixture, err := os.ReadFile(filepath.Join("testdata", "v1.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Run("opened", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		if err := os.WriteFile(path, fixture, 0o600); err != nil {
			t.Fatal(err)
		}
		for _, e := range openSteps {
			if !e.exists {
				continue
			}
			if err := e.open(t, path); !errors.Is(err, bolttable.ErrFormat) {
				t.Errorf("%s = %v, want ErrFormat", e.name, err)
			}
		}
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, fixture) {
			t.Errorf("the /v1 file changed (%v)", err)
		}
	})
	t.Run("beside a /v2 file", func(t *testing.T) {
		path := newStore(t)
		dir := filepath.Dir(path)
		if err := os.WriteFile(filepath.Join(dir, "v1.db"), fixture, 0o600); err != nil {
			t.Fatal(err)
		}
		before := snapshot(t, dir)
		closeDB(t, openStore(t, path))
		r, err := bolttable.OpenReadOnly(t.Context(), path, storeSchema(t), bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Close(closeContext(t)); err != nil {
			t.Fatal(err)
		}
		sameTree(t, dir, before)
	})
}

func TestUnknownNamespaceKept(t *testing.T) {
	old := storeSchema(t)
	ns, err := old.Namespace("old", bolttable.NamespaceOptions{ID: "old"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bolttable.DefineTable(ns, 'o', "rows", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "old.rows"}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, old, storeOptions(), nil)
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	before := namespaceBytes(t, path, "old")
	db = openStore(t, path)
	err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
		got, err := r.Declarations()
		if err != nil {
			return err
		}
		i := slices.IndexFunc(got, func(d bolttable.DeclarationDigest) bool { return d.Namespace == "old" })
		if i < 0 || got[i].Declared {
			t.Errorf("Declarations = %+v, want old listed with Declared false", got)
		}
		return nil
	})
	if err != nil {
		t.Error(err)
	}
	closeDB(t, db)
	if after := namespaceBytes(t, path, "old"); !slices.Equal(before, after) {
		t.Errorf("namespace old changed: %q, was %q", after, before)
	}
}

// namespaceBytes lists every key and value of namespace ns's bucket, at
// any depth, and its manifest.
func namespaceBytes(t *testing.T, path, ns string) []string {
	t.Helper()
	var out []string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		out = append(out, "manifest "+string(tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest")).Get([]byte(ns))))
		var walk func(prefix string, b *bbolt.Bucket) error
		walk = func(prefix string, b *bbolt.Bucket) error {
			return b.ForEach(func(k, v []byte) error {
				if v == nil {
					out = append(out, prefix+string(k)+"/")
					return walk(prefix+string(k)+"/", b.Bucket(k))
				}
				out = append(out, prefix+string(k)+"="+string(v))
				return nil
			})
		}
		if b := tx.Bucket([]byte(ns)); b != nil {
			return walk("", b)
		}
		out = append(out, "no bucket")
		return nil
	})
	return out
}
