package bolttable_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func TestCanonicalValuesStoreOneEncoding(t *testing.T) {
	var sets *bolttable.Table[uint64, tagSet]
	db, path := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		sets, err = bolttable.DefineTable(ns, 'c', "sets", bolttable.Uint64Key{}, bolttable.JSON[tagSet](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.sets"})
		if err != nil {
			t.Fatal(err)
		}
	})
	first, second := tagSet{Tags: []string{"b", "a"}}, tagSet{Tags: []string{"a", "b"}}
	if err := update(t, db, func(tx *bolttable.Tx) error { return sets.Put(tx, 1, &first) }); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if want := []string{"b", "a"}; !slices.Equal(first.Tags, want) {
		t.Errorf("Put changed the caller's value to %q, want %q", first.Tags, want)
	}
	mustPutIn(t, db, sets, 2, second)
	want := []byte(`{"tags":["a","b"]}`)
	for _, k := range []uint64{1, 2} {
		if v, ok := storedRow(t, db, sets, u64(k)); !ok || !bytes.Equal(v, want) {
			t.Errorf("row %d stored %q (%v), want the canonical %q", k, v, ok, want)
		}
	}

	syncs := countSyncs(t, path)
	before := servedID(t, db)
	writes := bucketWrites(t)
	mustPutIn(t, db, sets, 2, first)
	if n, _, _ := syncs.counts(); n != 0 || len(*writes) != 0 || servedID(t, db) != before {
		t.Errorf("a Put of the non-canonical form %q over its stored meaning: %d engine Commit calls, bucket writes %q, transaction ID %d; want none and %d",
			first.Tags,
			n, *writes, servedID(t, db), before)
	}
	wantClean(t, db)
}
