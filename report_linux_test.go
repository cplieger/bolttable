package bolttable_test

import (
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	sealedStoredArms["undeclared in Report"] = undeclaredSealedArm
}

// undeclaredSealedArm: an undeclared Sealed table counts whether or not it
// holds a row, and a declared one never does.
func undeclaredSealedArm(t *testing.T) {
	stored := contract{
		namespaces: []cns{{id: "app"}},
		tables: []ctable{
			{ns: "app", id: "app.t", name: "t", prefix: 1, rev: "a"},
			{ns: "app", id: "app.u", name: "u", prefix: 2, rev: "a", o: bolttable.TableOptions{Sealed: true}},
			{ns: "app", id: "app.v", name: "v", prefix: 3, rev: "a", o: bolttable.TableOptions{Sealed: true}},
			{ns: "app", id: "app.w", name: "w", prefix: 4, rev: "a", o: bolttable.TableOptions{Sealed: true}},
		},
	}
	path := createContract(t, stored)
	putRows(t, path, "app", "app.u", map[uint64]string{1: `{"n":1}`})
	putRows(t, path, "app", "app.w", map[uint64]string{1: `{"n":1}`})
	build := contract{namespaces: stored.namespaces, tables: []ctable{stored.tables[0], stored.tables[3]}}
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) {
		return bolttable.Open(t.Context(), path, build.schema(t), bolttable.Options{Name: "app"})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer closeDB(t, db)
	r, err := db.Report(t.Context())
	if err != nil || r.UndeclaredSealed != 2 {
		t.Errorf("Report = %+v, %v; want UndeclaredSealed 2", r, err)
	}
}
