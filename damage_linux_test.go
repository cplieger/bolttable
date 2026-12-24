package bolttable_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// noteStore is a store of eight notes with an index over their text.
type noteStore struct {
	path  string
	s     *bolttable.Schema
	notes *bolttable.Table[string, sealedRow]
	texts *bolttable.Index[string, sealedRow]
}

func newNoteStore(t *testing.T) *noteStore {
	n := &noteStore{path: filepath.Join(t.TempDir(), "x.db"), s: bolttable.Must(bolttable.NewSchema("app"))}
	ns := bolttable.Must(n.s.Namespace("app", bolttable.NamespaceOptions{ID: "app"}))
	n.notes = bolttable.Must(bolttable.DefineTable(ns, "notes", bolttable.StringKey{}, bolttable.JSON[sealedRow](), bolttable.TableOptions{ID: "app.notes", Form: 1}))
	n.texts = bolttable.Must(bolttable.DefineIndex(n.notes, "text", bolttable.IndexOptions{Revision: "1"}, func(_ string, r *sealedRow) ([]bolttable.Entry, error) {
		return []bolttable.Entry{{Key: []byte("list-" + r.Secret)}}, nil
	}))
	db, err := bolttable.Open(t.Context(), n.path, n.s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for i := range 8 {
			if err := n.notes.Put(tx, fmt.Sprintf("note-%d", i), &sealedRow{fmt.Sprintf("text-%d", i)}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return n
}

// damage changes from to to everywhere in the file.
func (n *noteStore) damage(t *testing.T, from, to string) {
	t.Helper()
	b := fileBytes(t, n.path)
	if !bytes.Contains(b, []byte(from)) {
		t.Fatalf("the file does not hold %q", from)
	}
	if err := os.WriteFile(n.path, bytes.ReplaceAll(b, []byte(from), []byte(to)), 0o600); err != nil {
		t.Fatal(err)
	}
}

// listed counts the notes the index leads to, each read through it.
func (n *noteStore) listed(t *testing.T, db *bolttable.DB) (count int, err error) {
	return count, db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return n.texts.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[string]) (bool, error) {
			_, _, err := n.texts.Row(r, h)
			count++
			return true, err
		})
	})
}

// TestIndexOutOfOrderIsBuiltAnew: a damaged index key that a search would
// stumble over is gone after the next start, and the damaged file stays.
func TestIndexOutOfOrderIsBuiltAnew(t *testing.T) {
	n := newNoteStore(t)
	n.damage(t, "list-text-5", "aist-text-5")
	c, err := bolttable.Look(t.Context(), n.path)
	if err != nil || c.Damaged() != 0 || fmt.Sprint(c.Tables[0].BadLists) != "[text]" {
		t.Errorf("Look = %+v, %v; want the index text named", c, err)
	}
	db, err := bolttable.Open(t.Context(), n.path, n.s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	if count, err := n.listed(t, db); err != nil || count != 8 {
		t.Errorf("the index leads to %d notes, %v; want 8", count, err)
	}
	if r, err := db.Report(t.Context()); err != nil || r.Copy == "" {
		t.Errorf("Report = %+v, %v; want the damaged file kept", r, err)
	}
}

// TestDamagedRecordKey: a record key that is out of place refuses the start,
// since the records beside it could be missed; DropDamaged goes on with the
// others and keeps the damaged one readable.
func TestDamagedRecordKey(t *testing.T) {
	n := newNoteStore(t)
	n.damage(t, `note-5`, `aote-5`)
	db, err := bolttable.Open(t.Context(), n.path, n.s, storeOptions())
	closeIfOpen(t, db)
	if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "1 damaged record") {
		t.Fatalf("Open = %v, want ErrUpgradeBlocked with one damaged record", err)
	}
	o := storeOptions()
	o.DropDamaged = true
	if db, err = bolttable.Open(t.Context(), n.path, n.s, o); err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	if count, err := n.listed(t, db); err != nil || count != 7 {
		t.Errorf("the index leads to %d notes, %v; want 7", count, err)
	}
	r, err := db.Report(t.Context())
	if err != nil || r.Damaged != 1 || !strings.Contains(string(fileBytes(t, r.DamagedFile)), `"text":"{\"secret\":\"text-5\"}"`) {
		t.Errorf("Report = %+v, %v; want the damaged record kept, its text readable", r, err)
	}
}
