package bolttable_test

import (
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// An open that empties a table delivers no change, and a reader that goes on
// from before it learns through Since that rows went.
func TestOpenTimeMarksAreNotDelivered(t *testing.T) {
	path := createContract(t, clearable())
	db, tables := openUnder(t, path, clearable(), bolttable.Options{Name: "app"})
	if err := db.Update(t.Context(), putRow(tables["app.t"], 1, 1)); err != nil {
		t.Fatal(err)
	}
	head0, _, _ := logState(t, db)
	closeDB(t, db)
	var seen changes
	build := clearable().revised("app.t", "b").revised("app.u", "b")
	db, tables = openUnder(t, path, build, bolttable.Options{Name: "app", OnCommit: seen.onCommit})
	if hasRow(t, db, tables["app.t"], 1) {
		t.Fatal("the open kept a row it could not convert")
	}
	wantFull(t, "Since from before the emptying open", since(t, db, head0, 10))
	head, _, _ := logState(t, db)
	if err := db.Update(t.Context(), putRow(tables["app.t"], 2, 2)); err != nil {
		t.Fatal(err)
	}
	if got := seen.all(); len(got) != 1 || got[0].Reserved != nil || got[0].Rev != head+1 {
		t.Errorf("OnCommit received %+v, want only the app commit at %d", got, head+1)
	}
}
