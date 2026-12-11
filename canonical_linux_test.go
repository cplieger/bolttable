package bolttable_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// tagSet is a set held as a slice, so every order of its tags means the
// same set.
type tagSet struct {
	Tags []string `json:"tags"`
}

func (s tagSet) Canonical() tagSet { return tagSet{Tags: slices.Sorted(slices.Values(s.Tags))} }

var _ bolttable.Canonical[tagSet] = tagSet{}

// pointerSet declares Canonical on its pointer, which JSON does not detect.
type pointerSet struct {
	Tags []string `json:"tags"`
}

func (s *pointerSet) Canonical() pointerSet {
	return pointerSet{Tags: slices.Sorted(slices.Values(s.Tags))}
}

func TestCanonicalValuesStoreOneEncoding(t *testing.T) {
	var sets *bolttable.Table[uint64, tagSet]
	var pointers *bolttable.Table[uint64, pointerSet]
	db, path := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		sets, err = bolttable.DefineTable(ns, 'c', "sets", bolttable.Uint64Key{}, bolttable.JSON[tagSet](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.sets"})
		if err != nil {
			t.Fatal(err)
		}
		pointers, err = bolttable.DefineTable(ns, 'p', "pointers", bolttable.Uint64Key{}, bolttable.JSON[pointerSet](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.pointers"})
		if err != nil {
			t.Fatal(err)
		}
	})
	first, second := tagSet{Tags: []string{"b", "a"}}, tagSet{Tags: []string{"a", "b"}}
	mustPutIn(t, db, sets, 1, first)
	mustPutIn(t, db, sets, 2, second)
	if want := []string{"b", "a"}; !slices.Equal(first.Tags, want) {
		t.Errorf("Put changed the caller's value to %q, want %q", first.Tags, want)
	}
	want := []byte(`{"tags":["a","b"]}`)
	for _, k := range []uint64{1, 2} {
		if v, ok := storedRow(t, db, sets, u64(k)); !ok || !bytes.Equal(v, want) {
			t.Errorf("row %d stored %q (%v), want the canonical %q", k, v, ok, want)
		}
	}

	syncs := countSyncs(t, path)
	before := servedID(t, db)
	writes := bucketWrites(t)
	mustPutIn(t, db, sets, 1, second)
	if n, _, _ := syncs.counts(); n != 0 || len(*writes) != 0 || servedID(t, db) != before {
		t.Errorf("a Put of the other form of the stored meaning: %d engine Commit calls, bucket writes %q, transaction ID %d; want none and %d",
			n, *writes, servedID(t, db), before)
	}

	mustPutIn(t, db, pointers, 1, pointerSet{Tags: []string{"b", "a"}})
	if v, _ := storedRow(t, db, pointers, u64(1)); !bytes.Equal(v, []byte(`{"tags":["b","a"]}`)) {
		t.Errorf("a Canonical on the pointer was detected: the row stored %q", v)
	}
	wantClean(t, db)
}
