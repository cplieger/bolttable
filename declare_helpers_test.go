package bolttable_test

import (
	"encoding/binary"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func defineIndex[K, V any](t *testing.T, tb *bolttable.Table[K, V], name string, unique bool, fn func(K, *V) ([]bolttable.Entry, error)) *bolttable.Index[K, V] {
	t.Helper()
	ix, err := bolttable.DefineIndex(tb, name, bolttable.IndexOptions{Unique: unique, Revision: "1"}, fn)
	if err != nil {
		t.Fatal(err)
	}
	return ix
}

func u64(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }

func cascadeOptions[PK, CK, CV any]() bolttable.CascadeOptions[PK, CK, CV] {
	return bolttable.CascadeOptions[PK, CK, CV]{Revision: "1"}
}

func mustCascade(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
