package bolttable_test

import (
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// TestMalformedLibraryRecordsRefused stores each fixed-width library
// record at a width it never has, and a staging bucket with no attempt
// record: a writable and a read-only open answer a *CorruptError
// CorruptRecord, the file byte-identical.
func TestMalformedLibraryRecordsRefused(t *testing.T) {
	put := func(key, value string) func(tx *bbolt.Tx) error {
		return func(tx *bbolt.Tx) error { return tx.Bucket(bolttable.LibraryBucket).Put([]byte(key), []byte(value)) }
	}
	for _, c := range []struct {
		name  string
		plant func(tx *bbolt.Tx) error
	}{
		{"fpkey", put("fpkey", "short")},
		{"generation", put("generation", "\x00\x01")},
		{"attempts", put("attempts", "\x00\x00\x00\x00\x00\x00\x00\x00\x01")},
		{"attempt", put("attempt", "\x01")},
		{"staging without attempt", func(tx *bbolt.Tx) error {
			_, err := tx.Bucket(bolttable.LibraryBucket).CreateBucket([]byte("staging"))
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, storedPair())
			writeEngine(t, path, c.plant)
			refusedUnchanged(t, path, storedPair(), func(t *testing.T, err error) {
				t.Helper()
				if !isCorrupt(err, bolttable.CorruptRecord) {
					t.Errorf("Open = %v, want a *CorruptError CorruptRecord", err)
				}
			})
			ro, err := bolttable.OpenReadOnly(t.Context(), path, storedPair().schema(t), bolttable.ReadOptions{})
			if ro != nil {
				closeAtEnd(t, ro)
			}
			if !isCorrupt(err, bolttable.CorruptRecord) {
				t.Errorf("OpenReadOnly = %v, want a *CorruptError CorruptRecord", err)
			}
		})
	}
}
