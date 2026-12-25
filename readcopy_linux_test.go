package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// texts answers the notes ReadCopy shows of the copy at from.
func texts(t *testing.T, a *noteApp[note1], from string, tables ...bolttable.TableRef) (notes, titles []string, err error) {
	t.Helper()
	err = a.db.ReadCopy(t.Context(), from, tables, func(r *bolttable.ReadTx) error {
		return errors.Join(
			a.notes.Scan(r, bolttable.Range{}, func(_ uint64, n *note1) (bool, error) { notes = append(notes, n.Text); return true, nil }),
			a.titles.Scan(r, bolttable.Range{}, func(_ uint64, n *note1) (bool, error) { titles = append(titles, n.Text); return true, nil }),
		)
	})
	return notes, titles, err
}

// TestReadCopy: the wanted tables of an old copy are read in today's form, with
// the app's part of a restore done, and neither the store nor the copy changes
// or keeps anything of it.
func TestReadCopy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.db")
	one := declareNotes[note1](t, path, "1", 1)
	one.open()
	one.add(one.notes, note1{"then"})
	cp := filepath.Join(t.TempDir(), "copy.db")
	bolttable.Must(one.db.CopyTo(t.Context(), cp))
	one.close()

	two := withStep(t, path)
	two.o.Restored = func(_ context.Context, tx *bolttable.Tx) error {
		return two.notes.Put(tx, 2, &note1{"by Restored"})
	}
	two.open()
	two.add(two.notes, note1{"now"})
	was, before := fileBytes(t, cp), fileBytes(t, path)
	notes, titles, err := texts(t, two, cp, two.notes)
	if err != nil || len(titles) != 0 || len(notes) != 2 || notes[0] != "then" || notes[1] != "by Restored" {
		t.Errorf("ReadCopy = %q, %q, %v; want the note of the copy and the one of Restored", notes, titles, err)
	}
	if notes, _, err = texts(t, two, cp, two.titles); err != nil || len(notes) != 1 {
		t.Errorf("a table nobody asked for holds %q (%v), want the one Restored wrote", notes, err)
	}
	if !bytes.Equal(fileBytes(t, cp), was) || !bytes.Equal(fileBytes(t, path), before) {
		t.Error("the copy or the store changed")
	}
	if n := names(t, workOf(path)); len(n) != 0 {
		t.Errorf("work/ holds %v", n)
	}
	// What was read may be written at once.
	noErr(t, two.db.ReadCopy(t.Context(), cp, []bolttable.TableRef{two.notes}, func(r *bolttable.ReadTx) error {
		n, _, err := two.notes.Get(r, 1)
		if err != nil {
			return err
		}
		return two.db.Update(t.Context(), func(tx *bolttable.Tx) error { return two.notes.Put(tx, 9, &n) })
	}))
	if n := two.count(two.notes); n != 3 {
		t.Errorf("the store holds %d notes, want 3", n)
	}
	two.close()
}

// TestReadCopyRefuses: what a restore would refuse, a copy too new, damaged
// where it is read, of another key or with a failing Restored, is refused, and
// damage elsewhere is not.
func TestReadCopyRefuses(t *testing.T) {
	a := declareNotes[note1](t, filepath.Join(t.TempDir(), "app.db"), "1", 1)
	a.open()
	a.add(a.notes, note1{"a damaged note"})
	a.add(a.notes, note1{"a whole note"})
	cp := filepath.Join(t.TempDir(), "copy.db")
	bolttable.Must(a.db.CopyTo(t.Context(), cp))
	noErr(t, os.WriteFile(cp, bytes.Replace(fileBytes(t, cp), []byte("a damaged note"), []byte("a damaged n0te"), 1), 0o600))
	if _, _, err := texts(t, a, cp, a.notes); !errors.Is(err, bolttable.ErrUpgradeBlocked) {
		t.Errorf("a damaged record that is wanted = %v, want ErrUpgradeBlocked", err)
	}
	if notes, _, err := texts(t, a, cp, a.titles); err != nil || len(notes) != 0 {
		t.Errorf("a damaged record elsewhere = %q, %v; want no matter", notes, err)
	}
	a.refuse = errors.New("not today")
	if _, _, err := texts(t, a, cp, a.titles); !errors.Is(err, a.refuse) {
		t.Errorf("a failing Restored = %v", err)
	}
	a.refuse = nil
	if _, _, err := texts(t, a, a.path, a.notes); !errors.Is(err, bolttable.ErrLocked) {
		t.Errorf("the store itself = %v, want ErrLocked", err)
	}
	other := declareNotes[note1](t, a.path, "1", 1)
	if err := a.db.ReadCopy(t.Context(), cp, []bolttable.TableRef{other.notes}, func(*bolttable.ReadTx) error { return nil }); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("a table of another schema = %v, want ErrMisuse", err)
	}
	if err := a.db.ReadCopy(t.Context(), cp, nil, nil); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("a nil function = %v, want ErrMisuse", err)
	}
	a.close()

	two := withStep(t, filepath.Join(t.TempDir(), "app.db"))
	two.open()
	bolttable.Must(two.db.CopyTo(t.Context(), cp+"2"))
	two.close()
	a.open()
	if _, _, err := texts(t, a, cp+"2", a.titles); !errors.Is(err, bolttable.ErrNewerBuild) {
		t.Errorf("a copy of a newer program = %v, want ErrNewerBuild", err)
	}
	a.close()

	k := newSealedStore(t)
	db := k.open("one")
	bolttable.Must(db.CopyTo(t.Context(), cp+"3"))
	closeDB(t, db)
	k.path, k.holds = filepath.Join(t.TempDir(), "x.db"), map[string]bool{"two": true}
	db = k.open("two")
	defer closeDB(t, db)
	if err := db.ReadCopy(t.Context(), cp+"3", []bolttable.TableRef{k.rows}, func(*bolttable.ReadTx) error { return nil }); !errors.Is(err, bolttable.ErrWrongKey) {
		t.Errorf("a copy of another key = %v, want ErrWrongKey", err)
	}
}
