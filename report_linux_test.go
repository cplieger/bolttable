package bolttable_test

import (
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	sealedStoredArms["undeclared in Report"] = undeclaredSealedArm
}

// Leave one undeclared Sealed table empty to catch a count that
// includes only populated undeclared tables.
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
	db, err := bolttable.Open(t.Context(), path, build.schema(t), bolttable.Options{Name: "app"})
	defer closeDB(t, wantStore(t, db, err))
	r, err := db.Report(t.Context())
	if err != nil || r.UndeclaredSealed != 2 {
		t.Errorf("Report = %+v, %v; want UndeclaredSealed 2", r, err)
	}
}
