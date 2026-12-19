package bolttable_test

import (
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// TestLibraryRecordWidths stores each fixed-width library record at a
// width it never has: a writable and a read-only open answer a
// *CorruptError CorruptRecord, the file byte-identical.
func TestLibraryRecordWidths(t *testing.T) {
	for _, c := range []struct{ key, value string }{
		{"fpkey", "short"},
		{"generation", "\x00\x01"},
		{"attempts", "\x00\x00\x00\x00\x00\x00\x00\x00\x01"},
		{"attempt", "\x01"},
	} {
		t.Run(c.key, func(t *testing.T) {
			path := createContract(t, storedPair())
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				return tx.Bucket(bolttable.LibraryBucket).Put([]byte(c.key), []byte(c.value))
			})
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
