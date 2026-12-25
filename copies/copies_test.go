package copies_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
	"github.com/cplieger/bolttable/v2/copies"
)

type row struct {
	Text string `json:"text"`
}

type app struct {
	set              *copies.Set
	data, accounts   *bolttabletest.Store
	notes, accounts2 *bolttable.Table[uint64, row]
}

func start(t *testing.T) *app {
	t.Helper()
	store := func(name string) (*bolttabletest.Store, *bolttable.Table[uint64, row]) {
		s := bolttable.Must(bolttable.NewSchema(name))
		ns := bolttable.Must(s.Namespace(name, bolttable.NamespaceOptions{ID: name}))
		tb := bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[row](), bolttable.TableOptions{ID: name + ".rows"}))
		return bolttabletest.NewStore(t, s, bolttable.Options{}), tb
	}
	a := &app{}
	a.data, a.notes = store("data")
	a.accounts, a.accounts2 = store("accounts")
	a.set = &copies.Set{
		App: "trial", Version: "1.0", Folder: filepath.Join(t.TempDir(), "copies"),
		Stores: []copies.Store{{DB: a.data.DB, Name: "data.db"}, {DB: a.accounts.DB, Name: "accounts.db", ByCommand: true}},
		Files: func(_ context.Context, dir string) error {
			if err := os.Mkdir(filepath.Join(dir, "chats"), 0o700); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(dir, "chats", "one.txt"), []byte("a chat"), 0o600)
		},
	}
	return a
}

func put(t *testing.T, db *bolttable.DB, tb *bolttable.Table[uint64, row], id uint64, text string) {
	t.Helper()
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tb.Put(tx, id, &row{text}) }); err != nil {
		t.Fatal(err)
	}
}

func text(t *testing.T, db *bolttable.DB, tb *bolttable.Table[uint64, row]) (s string) {
	t.Helper()
	if err := db.View(t.Context(), func(r *bolttable.ReadTx) error { v, _, err := tb.Get(r, 1); s = v.Text; return err }); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMakeCheckPlace(t *testing.T) {
	a := start(t)
	put(t, a.data.DB, a.notes, 1, "before")
	put(t, a.accounts.DB, a.accounts2, 1, "before")
	c, err := a.set.Make(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Files) != 3 || c.Files[0].Name != filepath.Join("chats", "one.txt") || c.Files[1].Store.Tables[0].Records != 1 {
		t.Errorf("files = %+v", c.Files)
	}
	if fi, err := os.Stat(a.set.Path(c.Name)); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("the folder: %v, %v", fi.Mode(), err)
	}
	if all, err := a.set.List(); err != nil || len(all) != 1 || all[0].Version != "1.0" {
		t.Errorf("List = %+v, %v", all, err)
	}
	if second, err := a.set.Make(t.Context()); err != nil || second.Name == c.Name { // within the same second
		t.Errorf("a second copy at once = %q, %v; want one beside %q", second.Name, err, c.Name)
	}
	put(t, a.data.DB, a.notes, 1, "after")
	put(t, a.accounts.DB, a.accounts2, 1, "after")
	if _, err := a.set.Place(t.Context(), c.Name); err != nil {
		t.Fatal(err)
	}
	a.data.Restart(t)
	a.accounts.Restart(t)
	if got := text(t, a.data.DB, a.notes); got != "before" {
		t.Errorf("the data after the restart = %q, want the copy's", got)
	}
	if got := text(t, a.accounts.DB, a.accounts2); got != "after" {
		t.Errorf("the accounts after the restart = %q, want them left alone", got)
	}
}

func TestCheckFindsAChange(t *testing.T) {
	for _, name := range []string{"data.db", filepath.Join("chats", "one.txt")} {
		a := start(t)
		put(t, a.data.DB, a.notes, 1, "before")
		c, err := a.set.Make(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(a.set.Path(c.Name), name)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		b[len(b)-1] ^= 1
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := a.set.Place(t.Context(), c.Name); err == nil {
			t.Errorf("Place of a copy whose %s changed = nil", name)
		}
		if r, err := a.data.DB.LastRestore(); r != nil || err != nil {
			t.Errorf("LastRestore = %+v, %v, want nothing laid ready", r, err)
		}
	}
}

func TestFailedMakeLeavesNothing(t *testing.T) {
	a := start(t)
	broken := errors.New("disk of the app")
	a.set.Files = func(context.Context, string) error { return broken }
	if _, err := a.set.Make(t.Context()); !errors.Is(err, broken) {
		t.Fatalf("Make = %v", err)
	}
	if f := a.set.Failed(); f == nil || !errors.Is(f.Err, broken) {
		t.Errorf("Failed = %+v", f)
	}
	if e, err := os.ReadDir(a.set.Folder); err != nil || len(e) != 0 {
		t.Errorf("the folder holds %v, %v", e, err)
	}
	a.set.Files = nil
	if _, err := a.set.Make(t.Context()); err != nil || a.set.Failed() != nil {
		t.Errorf("the next Make = %v, Failed %+v", err, a.set.Failed())
	}
}

// TestDaysKept ages copies by hand: the newest of each of seven days stays,
// what is not provably this app's is never touched.
func TestDaysKept(t *testing.T) {
	a := start(t)
	a.set.Files = nil
	if err := os.MkdirAll(a.set.Folder, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	old := func(at time.Time, app string) string {
		name := at.Format("20060102T150405Z")
		dir := a.set.Path(name)
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(copies.Copy{Name: name, App: app, Made: at, Files: []copies.CopyFile{{Name: "data.db"}}})
		if err := errors.Join(os.WriteFile(filepath.Join(dir, "data.db"), nil, 0o600), os.WriteFile(filepath.Join(dir, "copy.json"), b, 0o600)); err != nil {
			t.Fatal(err)
		}
		return name
	}
	var want []string
	gone := []string{}
	for d := 2; d <= 10; d++ {
		at := now.AddDate(0, 0, -d)
		late, early := old(at, "trial"), old(at.Add(-time.Second), "trial")
		if d <= 7 {
			want = append(want, late)
		} else {
			gone = append(gone, late)
		}
		gone = append(gone, early)
	}
	other := old(now.AddDate(0, 0, -20), "another")
	mine := old(now.AddDate(0, 0, -30), "trial")
	if err := os.WriteFile(filepath.Join(a.set.Path(mine), "letter.txt"), []byte("somebody's"), 0o600); err != nil {
		t.Fatal(err)
	}
	killed := a.set.Path(now.AddDate(0, 0, -3).Format("20060102T150405Z") + ".part")
	if err := os.Mkdir(killed, 0o700); err != nil {
		t.Fatal(err)
	}
	c, err := a.set.Make(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	all, err := a.set.List()
	if err != nil || len(all) != 7 || all[0].Name != c.Name {
		t.Fatalf("%d copies left, %v", len(all), err)
	}
	for i, name := range want {
		if all[i+1].Name != name {
			t.Errorf("copy %d = %s, want %s", i+1, all[i+1].Name, name)
		}
	}
	for _, name := range append(gone, filepath.Base(killed)) {
		if _, err := os.Stat(a.set.Path(name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is still there", name)
		}
	}
	for _, kept := range []string{filepath.Join(other, "copy.json"), filepath.Join(mine, "letter.txt")} {
		if _, err := os.Stat(a.set.Path(kept)); err != nil {
			t.Errorf("%s was removed: %v", kept, err)
		}
	}
}

// change flips a bit in the file name of the copy.
func change(t *testing.T, a *app, copied, name string) {
	t.Helper()
	path := filepath.Join(a.set.Path(copied), name)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestDamageInAStoreNobodyTakes: a restore of the data does not fail for the
// accounts, which it leaves alone; whoever checks everything hears of them.
func TestDamageInAStoreNobodyTakes(t *testing.T) {
	a := start(t)
	put(t, a.data.DB, a.notes, 1, "before")
	c, err := a.set.Make(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	put(t, a.data.DB, a.notes, 1, "after")
	change(t, a, c.Name, "accounts.db")
	if _, err := a.set.Check(t.Context(), c.Name); err == nil {
		t.Error("Check of the whole copy = nil")
	}
	if _, err := a.set.Check(t.Context(), c.Name, "data.db", filepath.Join("chats", "one.txt")); err != nil {
		t.Errorf("Check of the whole files = %v", err)
	}
	for _, name := range []string{"accounts.db", "nothing.db"} {
		if _, err := a.set.Check(t.Context(), c.Name, name); err == nil {
			t.Errorf("Check of %s = nil", name)
		}
	}
	if _, err := a.set.Place(t.Context(), c.Name); err != nil {
		t.Fatal(err)
	}
	a.data.Restart(t)
	if got := text(t, a.data.DB, a.notes); got != "before" {
		t.Errorf("the data after the restart = %q, want the copy's", got)
	}
}

// TestFailedPlaceLeavesTheEarlierOne: a second Place that fails does not take
// the first one back, whose caller was told that it waits; but stores never wait
// from two copies.
func TestFailedPlaceLeavesTheEarlierOne(t *testing.T) {
	a := start(t)
	put(t, a.data.DB, a.notes, 1, "before")
	good, err := a.set.Make(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// newer makes a copy in which the store named has a form this version does
	// not know, so laying it ready is refused.
	newer := func(name string) copies.Copy {
		t.Helper()
		s := bolttable.Must(bolttable.NewSchema(name))
		ns := bolttable.Must(s.Namespace(name, bolttable.NamespaceOptions{ID: name}))
		bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[row](), bolttable.TableOptions{ID: name + ".rows", Form: 2}))
		st := bolttabletest.NewStore(t, s, bolttable.Options{})
		set := &copies.Set{App: "trial", Version: "2.0", Folder: a.set.Folder, Stores: []copies.Store{{DB: a.data.DB, Name: "data.db"}, {DB: a.accounts.DB, Name: "accounts.db"}}}
		set.Stores[slices.IndexFunc(set.Stores, func(x copies.Store) bool { return x.Name == name+".db" })].DB = st.DB
		c, err := set.Make(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	waits := func(st *bolttabletest.Store) string {
		t.Helper()
		r, err := st.DB.LastRestore()
		if err != nil {
			t.Fatal(err)
		}
		if r == nil || r.State != bolttable.RestoreWaiting {
			return ""
		}
		return filepath.Base(filepath.Dir(r.From))
	}
	if _, err := a.set.Place(t.Context(), good.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := a.set.Place(t.Context(), newer("data").Name); !errors.Is(err, bolttable.ErrNewerBuild) {
		t.Errorf("Place of a newer copy = %v, want ErrNewerBuild", err)
	}
	if _, err := a.set.Place(t.Context(), "no such copy"); err == nil {
		t.Error("Place of no copy = nil")
	}
	if got := waits(a.data); got != good.Name {
		t.Errorf("waiting: %q, want still the first one, %q", got, good.Name)
	}
	// With two stores of which the first has been replaced already, nothing waits.
	a.set.Stores[1].ByCommand = false
	if _, err := a.set.Place(t.Context(), good.Name); err != nil {
		t.Fatal(err)
	}
	if _, err := a.set.Place(t.Context(), newer("accounts").Name); !errors.Is(err, bolttable.ErrNewerBuild) {
		t.Errorf("Place of a copy whose second store is newer = %v, want ErrNewerBuild", err)
	}
	if d, acc := waits(a.data), waits(a.accounts); d != "" || acc != "" {
		t.Errorf("waiting: %q and %q, want nothing of either copy", d, acc)
	}
}
