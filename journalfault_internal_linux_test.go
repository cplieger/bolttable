package bolttable

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.etcd.io/bbolt"
)

// TestClearedEntriesNamesAnEntryThatDoesNotSplit reads back a clear plan's
// journal entry: a readable value answers its entry, and a value that does
// not split answers no entries and an error naming the reset journal and
// the entry key's fingerprint under the file's key.
func TestClearedEntriesNamesAnEntryThatDoesNotSplit(t *testing.T) {
	e, err := bbolt.Open(filepath.Join(t.TempDir(), "f.db"), 0o600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	fpKey := []byte("0123456789abcdef0123456789abcdef")
	p := &plan{cleared: []clearedTable{{d: &tableDef{id: "app.t", ns: &Namespace{id: "app"}}}}, generation: 7}
	key := journalKey("app", "app.t", 7)
	if err := e.Update(func(tx *bbolt.Tx) error {
		lib, err := tx.CreateBucket(libraryBucket)
		if err != nil {
			return err
		}
		if err := lib.Put(fpKeyName, fpKey); err != nil {
			return err
		}
		j, err := lib.CreateBucket(journalBucket)
		if err != nil {
			return err
		}
		return j.Put(key, encodeJournalValue(ClearRequested, "", nil, time.Unix(1, 0), nil))
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.View(func(tx *bbolt.Tx) error {
		entries, err := p.clearedEntries(tx, nil)
		if err != nil || len(entries) != 1 || entries[0].Reason != ClearRequested {
			t.Errorf("clearedEntries = %+v, %v; want the one entry, reason %s", entries, err, ClearRequested)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(libraryBucket).Bucket(journalBucket).Put(key, []byte{0xff})
	}); err != nil {
		t.Fatal(err)
	}
	mac := hmac.New(sha256.New, fpKey)
	mac.Write(key)
	fp := hex.EncodeToString(mac.Sum(nil)[:8])
	if err := e.View(func(tx *bbolt.Tx) error {
		entries, err := p.clearedEntries(tx, nil)
		if entries != nil {
			t.Errorf("entries = %+v, want none", entries)
		}
		var ce *CorruptError
		if !errors.As(err, &ce) || ce.What != CorruptRecord || ce.Namespace != libraryName || ce.Table != "" || ce.Record != LibraryJournal || ce.Key != fp {
			t.Errorf("clearedEntries = %#v, want the journal entry's CorruptRecord with key %s", err, fp)
		}
		if err == nil || !strings.Contains(err.Error(), "(bolttable.journal, key "+fp+")") {
			t.Errorf("clearedEntries = %v, want its text to name the journal entry", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
