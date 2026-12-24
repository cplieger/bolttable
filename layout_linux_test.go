package bolttable_test

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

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

// TestFileOfAnotherLayoutIsLeftAlone: no call changes a file of an earlier
// or a later layout, a file of version 1 included.
func TestFileOfAnotherLayoutIsLeftAlone(t *testing.T) {
	served := bolttable.ServedLayout
	refuses := func(what, path string, layout uint32, want error) {
		t.Helper()
		defer bolttable.SetServedLayout(layout)()
		before := snapshot(t, filepath.Dir(path))
		for _, e := range openSteps {
			if e.exists {
				if err := e.open(t, path); !errors.Is(err, want) {
					t.Errorf("%s of %s = %v, want %v", e.name, what, err, want)
				}
			}
		}
		sameTree(t, filepath.Dir(path), before)
	}
	path := newStore(t)
	refuses("an earlier file", path, served+1, bolttable.ErrFormat)
	refuses("a newer file", path, served-1, bolttable.ErrNewerBuild)
	if got := storedLayout(t, path); got != served {
		t.Errorf("the layout record holds %d, want %d", got, served)
	}
	closeDB(t, openStore(t, path))

	fixture := fileBytes(t, filepath.Join("testdata", "v1.db"))
	v1 := newStore(t) // for its lock file and private directory
	noErr(t, os.WriteFile(v1, fixture, 0o600))
	refuses("a file of version 1", v1, served, bolttable.ErrFormat)
}
