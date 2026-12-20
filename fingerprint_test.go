package bolttable_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// fingerprintCase is one arm of TestFingerprintIsKeyedPerFile. A unit that
// adds a way to reach a file's key appends its arm from its own test file's
// init function.
type fingerprintCase struct {
	name string
	run  func(t *testing.T)
}

var fingerprintCases = []fingerprintCase{
	{"birth", fingerprintBirthArm},
}

func TestFingerprintIsKeyedPerFile(t *testing.T) {
	for _, c := range fingerprintCases {
		t.Run(c.name, c.run)
	}
}

var fingerprintForm = regexp.MustCompile(`^[0-9a-f]{16}$`)

// bornFile builds a bbolt file whose birth transaction wrote the
// fingerprint key, answering the key's fingerprint function and the stored
// key.
func bornFile(t *testing.T) (fp func([]byte) string, stored []byte) {
	t.Helper()
	db, err := bbolt.Open(filepath.Join(t.TempDir(), "x.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	err = returns(t, "the Update", func() error {
		return db.Update(func(tx *bbolt.Tx) error {
			var err error
			fp, err = bolttable.BirthFingerprintKey(tx)
			if err != nil {
				return err
			}
			stored = append([]byte(nil), tx.Bucket(bolttable.LibraryBucket).Get(bolttable.FingerprintKeyName)...)
			return nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	return fp, stored
}

func fingerprintBirthArm(t *testing.T) {
	key := []byte("alice@example.com")
	fp1, k1 := bornFile(t)
	fp2, k2 := bornFile(t)
	for _, k := range [][]byte{k1, k2} {
		if len(k) != 32 {
			t.Fatalf("stored fingerprint key holds %d bytes, want 32", len(k))
		}
	}
	a, b := fp1(key), fp2(key)
	if a == b {
		t.Errorf("one key gives fingerprint %s in two files", a)
	}
	for i, got := range []string{a, b} {
		mac := hmac.New(sha256.New, [][]byte{k1, k2}[i])
		mac.Write(key)
		if want := hex.EncodeToString(mac.Sum(nil)[:8]); got != want || !fingerprintForm.MatchString(got) {
			t.Errorf("fingerprint %q, want %q, the first 8 bytes of HMAC-SHA-256 in lowercase hex", got, want)
		}
	}
	if fp1(key) != a {
		t.Error("one key in one file gives two fingerprints")
	}
}
