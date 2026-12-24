package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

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
}

// readOnlyRefused requires OpenReadOnly of the file b to answer
// ErrInvalidFile naming check, with the file unchanged.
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
	refusedNaming(t, await(t, done, "OpenReadOnly's answer"), check)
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
	t.Run("beside a v2 file", func(t *testing.T) {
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
