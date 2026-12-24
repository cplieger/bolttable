package bolttable_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type note1 struct {
	Text string `json:"text"`
}
type note2 struct {
	Words []string `json:"words"`
}

// noteApp is an app with a kept group, one kept out of copies and one that can
// be fetched again.
type noteApp[V any] struct {
	t                   *testing.T
	s                   *bolttable.Schema
	notes, tabs, titles *bolttable.Table[uint64, V]
	o                   bolttable.Options
	path                string
	hook                int
	refuse              error
	db                  *bolttable.DB
}

func declareNotes[V any](t *testing.T, path, version string, form int) *noteApp[V] {
	a := &noteApp[V]{t: t, path: path, s: bolttable.Must(bolttable.NewSchema("copytrial"))}
	kept := bolttable.Must(a.s.Namespace("kept", bolttable.NamespaceOptions{ID: "app"}))
	open := bolttable.Must(a.s.Namespace("open", bolttable.NamespaceOptions{ID: "app.open", NotCopied: true}))
	scan := bolttable.Must(a.s.Namespace("scan", bolttable.NamespaceOptions{ID: "app.scan", Clearable: true}))
	table := func(ns *bolttable.Namespace, name string) *bolttable.Table[uint64, V] {
		return bolttable.Must(bolttable.DefineTable(ns, name, bolttable.Uint64Key{}, bolttable.JSON[V](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app." + name, Form: form}))
	}
	a.notes, a.tabs, a.titles = table(kept, "notes"), table(open, "tabs"), table(scan, "titles")
	bolttable.Must(bolttable.DefineIndex(a.notes, "all", bolttable.IndexOptions{Revision: "1"}, func(uint64, *V) ([]bolttable.Entry, error) { return []bolttable.Entry{{Key: []byte("x")}}, nil }))
	a.o = bolttable.Options{Name: "app", App: version, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Restored: func(_ context.Context, tx *bolttable.Tx) error {
		a.hook++
		return a.refuse
	}}
	return a
}

func (a *noteApp[V]) open() bolttable.Report {
	a.hook = 0
	a.db = bolttable.Must(bolttable.Open(a.t.Context(), a.path, a.s, a.o))
	return bolttable.Must(a.db.Report(a.t.Context()))
}
func (a *noteApp[V]) close() {
	c, f := context.WithTimeout(context.Background(), time.Minute)
	defer f()
	noErr(a.t, a.db.Close(c))
}
func (a *noteApp[V]) add(t *bolttable.Table[uint64, V], v V) (id uint64) {
	noErr(a.t, a.db.Update(a.t.Context(), func(tx *bolttable.Tx) (err error) {
		if id, err = t.NextID(tx); err != nil {
			return err
		}
		return t.Put(tx, id, &v)
	}))
	return id
}
func (a *noteApp[V]) count(t *bolttable.Table[uint64, V]) (n int) {
	noErr(a.t, a.db.View(a.t.Context(), func(r *bolttable.ReadTx) error {
		return t.Scan(r, bolttable.Range{}, func(uint64, *V) (bool, error) { n++; return true, nil })
	}))
	return n
}

// TestCopyRestoreGoBack walks one store through its copies: made, looked
// into, laid ready, taken back, applied, refused, forgotten, damaged, put in
// place by hand; back after an update; a lost and an unreadable file.
func TestCopyRestoreGoBack(t *testing.T) {
	d := t.TempDir()
	ctx := t.Context()
	want := func(what string, ok bool, more ...any) {
		t.Helper()
		if !ok {
			t.Errorf("%s: not so: %v", what, more)
		}
	}
	path := filepath.Join(d, "app.db")
	a := declareNotes[note1](t, path, "1.0", 1)
	want("a new store is new", a.open().New)
	for range 5 {
		a.add(a.notes, note1{"a note"})
	}
	a.add(a.tabs, note1{"tab"})
	a.add(a.titles, note1{"title"})
	cp := filepath.Join(d, "copy-1.db")
	c := bolttable.Must(a.db.CopyTo(ctx, cp))
	want("the copy says what is in it", c.Copy && len(c.Tables) == 3, c)
	_, err := a.db.CopyTo(ctx, cp)
	want("a copy never replaces a file", errors.Is(err, os.ErrExist), err)
	l := bolttable.Must(bolttable.Look(ctx, cp))
	want("look says the same", l.Copy && l.App == "1.0" && len(l.Tables) == 3 && l.Tables[0].Records == 5)

	for range 5 {
		a.add(a.notes, note1{"later"})
	}
	bolttable.Must(a.db.PlaceRestore(ctx, cp))
	want("it waits", bolttable.Must(a.db.LastRestore()).State == bolttable.RestoreWaiting)
	want("taken back", bolttable.Must(a.db.CancelRestore()) && bolttable.Must(a.db.LastRestore()) == nil && !bolttable.Must(a.db.CancelRestore()))
	a.close()
	want("nothing restored after taking back", a.open().Restore == nil && a.count(a.notes) == 10)
	bolttable.Must(a.db.PlaceRestore(ctx, cp))
	a.close()
	r := a.open()
	want("restored", r.Restore != nil && r.Restore.State == bolttable.RestoreDone && a.count(a.notes) == 5 && a.hook == 1, r.Restore, a.count(a.notes), a.hook)
	want("left-out groups are to fill", fmt.Sprint(r.ToFill) == "[app.open app.scan]" && a.count(a.tabs) == 0, r.ToFill)
	want("no number twice", a.add(a.notes, note1{"new"}) == 11)
	want("the replaced file stays", len(bolttable.Must(bolttable.Copies(path, nil))) == 1 && r.Copy != "")
	a.close()
	r = a.open()
	want("only once", a.hook == 0 && a.count(a.notes) == 6 && r.Restore.State == bolttable.RestoreDone)

	a.refuse = errors.New("not today")
	bolttable.Must(a.db.PlaceRestore(ctx, cp))
	a.close()
	r = a.open()
	want("the app refuses: as it was", r.Restore.State == bolttable.RestoreFailed && strings.Contains(r.Restore.Problem, "restored") && a.count(a.notes) == 6, r.Restore)
	a.refuse = nil

	bolttable.Must(a.db.PlaceRestore(ctx, cp))
	note := filepath.Join(d, ".app.db.bolttable", "restore.json")
	i := bolttable.Must(a.db.LastRestore())
	i.Placed = i.Placed.Add(-20 * time.Minute)
	noErr(t, os.WriteFile(note, bolttable.Must(json.Marshal(i)), 0o600))
	a.close()
	r = a.open()
	want("forgotten: only reported", r.Restore.State == bolttable.RestoreExpired && a.count(a.notes) == 6, r.Restore)
	a.close()

	// a damaged copy
	bad := filepath.Join(d, "bad.db")
	raw := bolttable.Must(os.ReadFile(cp))
	at := strings.Index(string(raw), "a note")
	raw[at] ^= 1
	noErr(t, os.WriteFile(bad, raw, 0o600))
	a.open()
	_, err = a.db.PlaceRestore(ctx, bad)
	want("a damaged copy is refused", errors.Is(err, bolttable.ErrCorrupt), err)
	a.close()

	// by hand
	noErr(t, os.Rename(path, filepath.Join(d, "away.db")))
	noErr(t, os.WriteFile(path, bolttable.Must(os.ReadFile(cp)), 0o600))
	r = a.open()
	want("put there by hand: the same treatment", a.hook == 1 && a.count(a.notes) == 5 && r.Copy != "" && !bolttable.Must(bolttable.Look(ctx, r.Copy)).Tables[0].LeftOut)
	a.close()

	// an update, then back
	v2 := declareNotes[note2](t, path, "2.0", 2)
	noErr(t, bolttable.DefineStep(v2.notes, 1, bolttable.Uint64Key{}, bolttable.JSON[note1](bolttable.JSONOptions{}), func(k uint64, r *note1) (uint64, *note2, error) { return k, &note2{strings.Fields(r.Text)}, nil }))
	noErr(t, bolttable.DefineStep(v2.tabs, 1, bolttable.Uint64Key{}, bolttable.JSON[note1](bolttable.JSONOptions{}), func(k uint64, r *note1) (uint64, *note2, error) { return k, &note2{strings.Fields(r.Text)}, nil }))
	v2.open()
	v2.add(v2.notes, note2{})
	want("updated", v2.count(v2.notes) == 6 && v2.hook == 0)
	_, err = bolttable.GoBack(ctx, path, nil)
	want("no going back while it runs", err != nil, err)
	v2.close()
	g := bolttable.Must(bolttable.GoBack(ctx, path, nil))
	r = a.open()
	want("gone back, the old program runs", a.count(a.notes) == 5 && a.hook == 1, g)
	a.close()
	want("an old copy in the new program", bolttable.Must(bolttable.Restore(ctx, path, cp, v2.s, v2.o)).Restore.State == bolttable.RestoreDone && v2.hook == 1)
	v2.open()
	want("converted on the way", v2.count(v2.notes) == 5)
	cp2 := filepath.Join(d, "copy-2.db")
	bolttable.Must(v2.db.CopyTo(ctx, cp2))
	v2.close()
	_, err = bolttable.Restore(ctx, path, cp2, a.s, a.o)
	want("a newer copy is refused by the older program", errors.Is(err, bolttable.ErrNewerBuild), err)

	// the file is lost, or not readable any more
	noErr(t, os.Remove(path))
	_, err = bolttable.Open(ctx, path, v2.s, v2.o)
	want("lost: no new empty file", err != nil)
	bolttable.Must(bolttable.Restore(ctx, path, cp2, v2.s, v2.o))
	v2.open()
	want("lost: restored", v2.count(v2.notes) == 5)
	v2.close()
	noErr(t, os.WriteFile(path, []byte("rubbish"), 0o600))
	r = bolttable.Must(bolttable.Restore(ctx, path, cp2, v2.s, v2.o))
	v2.open()
	want("unreadable: restored, the rubbish kept", v2.count(v2.notes) == 5 && string(bolttable.Must(os.ReadFile(r.Copy))) == "rubbish")
	v2.close()
	other := filepath.Join(d, "fresh", "app.db")
	noErr(t, os.Mkdir(filepath.Dir(other), 0o700))
	bolttable.Must(bolttable.Restore(ctx, other, cp2, v2.s, v2.o))
	v2.path = other
	r = v2.open()
	want("first start with a copy", v2.count(v2.notes) == 5 && !r.New)
	v2.close()
}
