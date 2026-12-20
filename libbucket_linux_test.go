package bolttable_test

import (
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// TestMalformedLibraryRecordsRefused stores each fixed-width library
// record at a width it never has, and each upgrade record in a shape this
// library never writes: a writable and a read-only open answer a
// *CorruptError CorruptRecord, the file byte-identical.
func TestMalformedLibraryRecordsRefused(t *testing.T) {
	put := func(key, value string) func(tx *bbolt.Tx) error {
		return func(tx *bbolt.Tx) error { return tx.Bucket(bolttable.LibraryBucket).Put([]byte(key), []byte(value)) }
	}
	bucket := func(name string) func(tx *bbolt.Tx) error {
		return func(tx *bbolt.Tx) error {
			_, err := tx.Bucket(bolttable.LibraryBucket).CreateBucket([]byte(name))
			return err
		}
	}
	all := func(plants ...func(tx *bbolt.Tx) error) func(tx *bbolt.Tx) error {
		return func(tx *bbolt.Tx) error {
			for _, p := range plants {
				if err := p(tx); err != nil {
					return err
				}
			}
			return nil
		}
	}
	retired := func(name string, record bool) func(tx *bbolt.Tx) error {
		return func(tx *bbolt.Tx) error {
			r, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("retired"))
			if err != nil {
				return err
			}
			if record {
				return r.Put([]byte(name), []byte("x"))
			}
			_, err = r.CreateBucket([]byte(name))
			return err
		}
	}
	zero, one, two := "\x00\x00\x00\x00\x00\x00\x00\x00", "\x00\x00\x00\x00\x00\x00\x00\x01", "\x00\x00\x00\x00\x00\x00\x00\x02"
	for _, c := range []struct {
		name  string
		plant func(tx *bbolt.Tx) error
	}{
		{"fpkey", put("fpkey", "short")},
		{"generation", put("generation", "\x00\x01")},
		{"attempts", put("attempts", "\x00\x00\x00\x00\x00\x00\x00\x00\x01")},
		{"attempt", put("attempt", "\x01")},
		{"staging without attempt", bucket("staging")},
		{"attempt a bucket", bucket("attempt")},
		{"staging a record", all(put("attempts", one), put("attempt", one), put("staging", "x"))},
		{"attempt not the last issued", all(put("attempts", two), put("attempt", one), bucket("staging"))},
		{"attempt with none issued", all(put("attempt", zero), bucket("staging"))},
		{"attempt zero, as the last issued", all(put("attempts", zero), put("attempt", zero), bucket("staging"))},
		{"attempts a bucket", bucket("attempts")},
		{"attempts zero", put("attempts", zero)},
		{"retired a record", all(put("attempts", one), put("retired", "x"))},
		{"retired holding a record", all(put("attempts", one), retired(one, true))},
		{"retired with none issued", retired(one, false)},
		{"retired above the last issued", all(put("attempts", one), retired(two, false))},
		{"retired at zero", all(put("attempts", one), retired(zero, false))},
		{"retired by a short name", all(put("attempts", one), retired("\x01", false))},
		{"retired at the attempt in progress", all(put("attempts", one), put("attempt", one), bucket("staging"), retired(one, false))},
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
	t.Run("an interrupted attempt beside an earlier one's retired buckets", func(t *testing.T) {
		path := createContract(t, storedPair())
		writeEngine(t, path, all(put("attempts", two), put("attempt", two), bucket("staging"), retired(one, false)))
		db, err := bolttable.Open(t.Context(), path, storedPair().schema(t), storeOptions())
		if err != nil {
			t.Fatalf("Open = %v, want the records a crash after an earlier clear leaves accepted", err)
		}
		closeDB(t, db)
	})
}
