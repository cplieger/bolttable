package bolttable_test

import (
	"bytes"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// peopleRows is the rows bucket of oldPeople's table.
func peopleRows(tx *bbolt.Tx) *bbolt.Bucket {
	return tx.Bucket([]byte("app")).Bucket([]byte("app.people")).Bucket([]byte("r"))
}

// Every single changed bit of a stored record is noticed, by a read and by
// an update, and the update leaves the file as it was.
func TestChangedBitInARecordIsNoticed(t *testing.T) {
	path, _ := oldPeople(t, ownMail)
	var key, stored []byte
	readEngine(t, path, func(tx *bbolt.Tx) error {
		k, v := peopleRows(tx).Cursor().First()
		key, stored = bytes.Clone(k), bytes.Clone(v)
		return nil
	})
	p := newPeople(false)
	for bit := range len(stored) * 8 {
		changed := bytes.Clone(stored)
		changed[bit/8] ^= 1 << (bit % 8)
		writeEngine(t, path, func(tx *bbolt.Tx) error { return peopleRows(tx).Put(key, changed) })
		db, err := p.open(t, path)
		if err != nil {
			t.Fatal(err)
		}
		err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
			v, found, err := p.table.Get(r, 1)
			if err == nil {
				t.Errorf("bit %d changed and the read answers %v, %v", bit, v, found)
			}
			return err
		})
		if !errors.Is(err, bolttable.ErrCorrupt) {
			t.Errorf("bit %d: the read answers %v, want ErrCorrupt", bit, err)
		}
		closeDB(t, db)
		if bit%16 != 0 {
			continue // an update reads the record the same way
		}
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if db, err := newPeople(true).open(t, path); !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "1 damaged records") {
			if err == nil {
				closeDB(t, db)
			}
			t.Fatalf("bit %d: the update answers %v, want it refused for one damaged record", bit, err)
		}
		after, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Fatalf("bit %d: the refused update changed the file", bit)
		}
	}
}

// A record in another one's place is damage, though it is whole in itself.
func TestRecordInAnothersPlaceIsNoticed(t *testing.T) {
	path, _ := oldPeople(t, ownMail)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		c := peopleRows(tx).Cursor()
		_, first := c.First()
		first = bytes.Clone(first)
		k, _ := c.Next()
		return peopleRows(tx).Put(bytes.Clone(k), first)
	})
	p := newPeople(false)
	db, err := p.open(t, path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
		_, _, err := p.table.Get(r, 2)
		return err
	})
	if !errors.Is(err, bolttable.ErrCorrupt) {
		t.Errorf("the read answers %v, want ErrCorrupt", err)
	}
}
