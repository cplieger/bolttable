package bolttable_test

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// The three forms of an app's locks: form 1 keeps a note, form 2 a list of
// notes, form 3 writes the language mo as ro, in the key too.
type (
	lock1 struct {
		Note string `json:"note"`
	}
	lock2 struct {
		Notes []string `json:"notes"`
	}
	lockCase struct {
		form      int
		merge     bool
		skipStep  int
		clearable bool
	}
)

func noteToNotes(k string, v *lock1) (string, *lock2, error) {
	switch v.Note {
	case "drop":
		return "", nil, bolttable.ErrDrop
	case "fail":
		return "", nil, errors.New("cannot read the note")
	}
	return k, &lock2{Notes: []string{v.Note}}, nil
}

func moToRo(k string, v *lock2) (string, *lock2, error) {
	if rest, ok := strings.CutPrefix(k, "mo/"); ok {
		k = "ro/" + rest
	}
	return k, v, nil
}

func joinNotes(_ string, a, b *lock2) (*lock2, error) {
	return &lock2{Notes: append(a.Notes, b.Notes...)}, nil
}

func (c lockCase) steps(t *testing.T, tb bolttable.TableRef) {
	t.Helper()
	if c.form > 1 && c.skipStep != 1 {
		if err := bolttable.DefineStep(tb, 1, bolttable.StringKey{}, bolttable.JSON[lock1](bolttable.JSONOptions{}), noteToNotes); err != nil {
			t.Fatal(err)
		}
	}
	if c.form > 2 && c.skipStep != 2 {
		if err := bolttable.DefineStep(tb, 2, bolttable.StringKey{}, bolttable.JSON[lock2](bolttable.JSONOptions{}), moToRo); err != nil {
			t.Fatal(err)
		}
	}
}

func (c lockCase) options() bolttable.TableOptions {
	return bolttable.TableOptions{ID: "app.locks", Form: c.form}
}

func (c lockCase) namespace() (*bolttable.Schema, *bolttable.Namespace) {
	s := bolttable.Must(bolttable.NewSchema("app"))
	return s, bolttable.Must(s.Namespace("app", bolttable.NamespaceOptions{ID: "app", Clearable: c.clearable}))
}

// oldLocks makes a closed store of form 1 with rows, key to note.
func oldLocks(t *testing.T, clearable bool, rows map[string]string) string {
	t.Helper()
	s, ns := lockCase{form: 1, clearable: clearable}.namespace()
	tb := bolttable.Must(bolttable.DefineTable(ns, 'l', "locks", bolttable.StringKey{}, bolttable.JSON[lock1](bolttable.JSONOptions{}), lockCase{form: 1}.options()))
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, bolttable.Options{Name: "app"}, func(tx *bolttable.Tx) error {
		for k, note := range rows {
			if err := tb.Put(tx, k, &lock1{Note: note}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// openLocks opens path in form 2 or 3 and answers its rows, key to notes
// joined by commas. A list over the notes must find every row.
func openLocks(t *testing.T, path string, c lockCase) (map[string]string, error) {
	t.Helper()
	s, ns := c.namespace()
	tb := bolttable.Must(bolttable.DefineTable(ns, 'l', "locks", bolttable.StringKey{}, bolttable.JSON[lock2](bolttable.JSONOptions{}), c.options()))
	byNote := bolttable.Must(bolttable.DefineIndex(tb, "note", bolttable.IndexOptions{Revision: "a"}, func(_ string, v *lock2) (out []bolttable.Entry, _ error) {
		for _, n := range v.Notes {
			out = append(out, bolttable.Entry{Key: []byte(n)})
		}
		return out, nil
	}))
	c.steps(t, tb)
	if c.merge {
		if err := bolttable.DefineMerge(tb, joinNotes); err != nil {
			t.Fatal(err)
		}
	}
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
	if err != nil {
		return nil, err
	}
	defer closeDB(t, db)
	got, listed := map[string]string{}, map[string]string{}
	err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
		if err := tb.Scan(r, bolttable.Range{}, func(k string, v *lock2) (bool, error) {
			got[k] = strings.Join(v.Notes, ",")
			return true, nil
		}); err != nil {
			return err
		}
		return byNote.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[string]) (bool, error) {
			listed[h.RowKey] = strings.TrimPrefix(listed[h.RowKey]+","+string(h.IndexKey), ",")
			return true, nil
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(got, listed) {
		t.Errorf("the list holds %v, the rows %v", listed, got)
	}
	return got, nil
}

func TestConversion(t *testing.T) {
	for name, c := range map[string]struct {
		lockCase
		clearable bool // the stored kind
		rows      map[string]string
		want      map[string]string // nil: refused with the file unchanged
		says      string            // in the refusal
	}{
		"one step": {lockCase: lockCase{form: 2}, rows: map[string]string{"en/a": "x", "mo/a": "y"}, want: map[string]string{"en/a": "x", "mo/a": "y"}},
		"two steps, a release skipped, a key changed": {
			lockCase: lockCase{form: 3}, rows: map[string]string{"en/a": "x", "mo/b": "y"}, want: map[string]string{"en/a": "x", "ro/b": "y"},
		},
		"two records on one key":  {lockCase: lockCase{form: 3}, rows: map[string]string{"mo/a": "x", "ro/a": "y"}, says: "1 records come to a key"},
		"two records merged":      {lockCase: lockCase{form: 3, merge: true}, rows: map[string]string{"mo/a": "x", "ro/a": "y", "ru/a": "z"}, want: map[string]string{"ro/a": "x,y", "ru/a": "z"}},
		"a record dropped":        {lockCase: lockCase{form: 2}, rows: map[string]string{"a": "drop", "b": "x"}, want: map[string]string{"b": "x"}},
		"a step fails":            {lockCase: lockCase{form: 2}, rows: map[string]string{"a": "fail", "b": "x"}, says: "cannot read the note"},
		"a kept table, no step":   {lockCase: lockCase{form: 2, skipStep: 1}, rows: map[string]string{"a": "x"}, says: "no step from form 1 to 2"},
		"clearable, no step":      {lockCase: lockCase{form: 2, skipStep: 1, clearable: true}, clearable: true, rows: map[string]string{"a": "x"}, want: map[string]string{}},
		"clearable with its step": {lockCase: lockCase{form: 2, clearable: true}, clearable: true, rows: map[string]string{"a": "x"}, want: map[string]string{"a": "x"}},
	} {
		t.Run(name, func(t *testing.T) {
			path := oldLocks(t, c.clearable, c.rows)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(bolttable.SetSortBytes(1))
			got, err := openLocks(t, path, c.lockCase)
			if c.want != nil {
				if err != nil {
					t.Fatal(err)
				}
				if !maps.Equal(got, c.want) {
					t.Errorf("rows %v, want %v", got, c.want)
				}
				return
			}
			if err == nil {
				t.Fatalf("the update went through with %v, want it refused", got)
			}
			if !strings.Contains(err.Error(), c.says) {
				t.Errorf("the refusal %q does not say %q", err, c.says)
			}
			after, rerr := os.ReadFile(path)
			if rerr != nil {
				t.Fatal(rerr)
			}
			if !bytes.Equal(before, after) || len(copyNumbers(t, path)) != 0 {
				t.Error("the refused update changed the file or left a copy")
			}
		})
	}
}

// A stored field the old type of a step has no place for is a forgotten
// one: the update refuses.
func TestConversionRefusesAFieldNobodyKnows(t *testing.T) {
	type coloured struct {
		Note   string `json:"note"`
		Colour string `json:"colour,omitempty"`
	}
	s, ns := lockCase{form: 1}.namespace()
	tb := bolttable.Must(bolttable.DefineTable(ns, 'l', "locks", bolttable.StringKey{}, bolttable.JSON[coloured](bolttable.JSONOptions{}), lockCase{form: 1}.options()))
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bolttable.Create(t.Context(), path, s, bolttable.Options{Name: "app"}, func(tx *bolttable.Tx) error {
		return errors.Join(tb.Put(tx, "a", &coloured{Note: "x", Colour: "red"}), tb.Put(tx, "b", &coloured{Note: "y"}))
	})
	if err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	_, err = openLocks(t, path, lockCase{form: 2})
	if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), "1 with a member") {
		t.Fatalf("the open answers %v, want it blocked for one record", err)
	}
}

func TestOlderProgramRefusesANewerForm(t *testing.T) {
	path := oldLocks(t, false, map[string]string{"mo/a": "x"})
	t.Cleanup(bolttable.SetSortBytes(1 << 20))
	if _, err := openLocks(t, path, lockCase{form: 3}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := openLocks(t, path, lockCase{form: 2})
	if err == nil {
		t.Fatalf("form 2 opened a file of form 3 with %v", got)
	}
	if !errors.Is(err, bolttable.ErrNewerBuild) || !strings.Contains(err.Error(), "form 3") {
		t.Errorf("the open answers %v, want ErrNewerBuild naming form 3", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Error("the refused open changed the file")
	}
}

func TestStepDeclarations(t *testing.T) {
	s, ns := lockCase{form: 3}.namespace()
	tb := bolttable.Must(bolttable.DefineTable(ns, 'l', "locks", bolttable.StringKey{}, bolttable.JSON[lock2](bolttable.JSONOptions{}), lockCase{form: 3}.options()))
	lockCase{form: 3, skipStep: 2}.steps(t, tb)
	if err := s.Seal(); !errors.Is(err, bolttable.ErrMisuse) || !strings.Contains(err.Error(), "form 2 has none") {
		t.Errorf("a gap in the steps seals with %v", err)
	}

	s, ns = lockCase{form: 2}.namespace()
	tb1 := bolttable.Must(bolttable.DefineTable(ns, 'l', "locks", bolttable.StringKey{}, bolttable.JSON[lock1](bolttable.JSONOptions{}), lockCase{form: 2}.options()))
	lockCase{form: 2}.steps(t, tb1)
	if err := s.Seal(); !errors.Is(err, bolttable.ErrMisuse) || !strings.Contains(err.Error(), "lock2") {
		t.Errorf("a step to another type than the table's seals with %v", err)
	}
}
