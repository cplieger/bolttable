package bolttable_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// The open's planning read names a stored name outside the ID rules as
// [*], so a file's own bytes never reach the error.
func TestOpenNamesStoredNamesOutsideIDRulesAsStar(t *testing.T) {
	const planted = "/srv/secret\nforged"
	for _, c := range []struct {
		name   string
		change func(tx *bbolt.Tx) error
		ns, tb string
	}{
		{"a namespace bucket no manifest records", func(tx *bbolt.Tx) error {
			_, err := tx.CreateBucket([]byte(planted))
			return err
		}, "[*]", ""},
		{"a table bucket the manifest does not record", func(tx *bbolt.Tx) error {
			_, err := tx.Bucket([]byte("app")).CreateBucket([]byte(planted))
			return err
		}, "app", "[*]"},
		{"a manifest key holding a bucket", func(tx *bbolt.Tx) error {
			_, err := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest")).CreateBucket([]byte(planted))
			return err
		}, "[*]", ""},
		{"another schema name", func(tx *bbolt.Tx) error {
			return tx.Bucket(bolttable.LibraryBucket).Put([]byte("schema"), []byte(planted))
		}, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := newStore(t)
			writeEngine(t, path, c.change)
			err := openSteps[0].open(t, path)
			if err == nil || strings.Contains(err.Error(), "/srv") || strings.Contains(err.Error(), "\n") {
				t.Fatalf("Open = %q, want an error without the planted name", err)
			}
			if c.ns == "" {
				if !errors.Is(err, bolttable.ErrFormat) || !strings.Contains(err.Error(), "[*]") {
					t.Errorf("Open = %v, want ErrFormat naming the file's schema [*]", err)
				}
				return
			}
			ce, ok := errors.AsType[*bolttable.CorruptError](err)
			if !ok || ce.What != bolttable.CorruptManifest || ce.Namespace != c.ns || ce.Table != c.tb {
				t.Errorf("Open = %v, want CorruptManifest naming %s and %q", err, c.ns, c.tb)
			}
		})
	}
}
