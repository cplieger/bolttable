package bolttable_test

import (
	"maps"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// A rollback sequence runs three builds over one file, the first
// creating it; rows are written after an open, in that build's encoding,
// and every table's rows are checked after every open.

type rollbackOpen struct {
	outcome outcome // nil for the first build, which creates the file
	rows    map[string]map[uint64]string
	build   contract
}

func TestRollbackSequences(t *testing.T) {
	base := storedPair()
	withTableAt := func(c contract, id string, prefix byte) contract {
		return contract{namespaces: c.namespaces, tables: append(slices.Clone(c.tables), ctable{ns: "app", id: id, prefix: prefix, rev: "a"})}
	}
	unique := base.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareIndex(t, tables["app.t"], "by_n", "u1", true)
	})
	byM := func(revision string) contract {
		return base.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], "by_m", revision, false)
		})
	}
	holding := valued(base, jsonValue[holdRow]())
	held := map[string]map[uint64]string{"app.t": {1: `{"hold":"h","n":1}`, 2: `{"n":2}`}}
	n1 := map[string]map[uint64]string{"app.t": {1: `{"n":1}`}}
	for _, c := range []struct {
		name  string
		opens [3]rollbackOpen
	}{
		{"a hotfix rewrites rows without a newer member", [3]rollbackOpen{
			{build: base},
			{build: holding, outcome: opens(nil), rows: held},
			{build: base, outcome: refusesAt(func(path string) []bolttable.Difference {
				return []bolttable.Difference{diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(1))))}
			})},
		}},
		{"an older build declares a table the newer lacks", [3]rollbackOpen{
			{build: base},
			{build: withTableAt(base, "app.v", 3), outcome: opens(map[string]uint64{"app.v": 2}), rows: map[string]map[uint64]string{"app.v": {1: `{"n":1}`}}},
			{build: base, outcome: opensUnchanged},
		}},
		{"a hotfix's table at the prefix main declares next", [3]rollbackOpen{
			{build: base},
			{build: withTableAt(base, "app.h", 3), outcome: opens(map[string]uint64{"app.h": 2}), rows: map[string]map[uint64]string{"app.h": {1: `{"n":1}`}}},
			{build: withTableAt(base, "app.m", 3), outcome: refusesWith(diff("app", "app.m", finding(bolttable.FindingReserved, "prefix 3 (held by table [*])")))},
		}},
		{"a hotfix lacks a canary's unique index", [3]rollbackOpen{
			{build: unique, rows: n1},
			{build: base, outcome: refusesWith(diff("app", "app.t", finding(bolttable.FindingConstraint, "unique index [*] (revision [*])")))},
			{build: unique, outcome: opensUnchanged},
		}},
		{"a unique index removed by its tombstone, then restored", [3]rollbackOpen{
			{build: unique, rows: n1},
			{
				build: base.with("app.t", func(d *ctable) {
					d.removals = []bolttable.Removal{{Kind: bolttable.RemoveIndex, Name: "by_n", Revision: "u1"}}
				}),
				outcome: blocked("the constraint removal", "app.t", "unique index by_n (revision u1)"),
			},
			{build: unique, outcome: opensUnchanged},
		}},
		{"a dropped member comes back", [3]rollbackOpen{
			{build: holding, rows: held},
			{build: base.with("app.t", func(d *ctable) { d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}} }), outcome: opens(nil)},
			{build: holding, outcome: refusesWith(diff("app", "app.t", finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`)))},
		}},
		{"a rollback over a namespace a newer build made durable", [3]rollbackOpen{
			{build: base.kind("app", true)},
			{build: holding, outcome: opens(nil), rows: held},
			{build: base.kind("app", true), outcome: refusesAt(func(path string) []bolttable.Difference {
				return []bolttable.Difference{diff("app", "app.t",
					storedAsKept("a+j1"),
					notKept(fileFingerprint(t, path, []byte("hold")), fileFingerprint(t, path, rowKey(1))))}
			})},
		}},
		{"a structure declared at another revision", [3]rollbackOpen{
			{build: byM("i1"), rows: n1},
			{build: byM("i2"), outcome: blocked("the rebuild", "app.t", "index by_m (revision i2)")},
			{build: byM("i1"), outcome: opensUnchanged},
		}},
		{"a rollback turns Silent on", [3]rollbackOpen{
			{build: base, rows: n1},
			{build: base.with("app.t", func(d *ctable) { d.o.Silent = true }), outcome: opens(nil)},
			{build: base, outcome: opens(nil)},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, c.opens[0].build)
			written := map[string]map[uint64]string{}
			for i, o := range c.opens {
				if o.outcome != nil {
					o.outcome(t, path, o.build, "build-"+string(rune('a'+i)))
				}
				for id, rows := range o.rows {
					putRows(t, path, "app", id, rows)
					if written[id] == nil {
						written[id] = map[uint64]string{}
					}
					maps.Copy(written[id], rows)
				}
				wantStoredRows(t, path, written)
			}
		})
	}
}

// wantStoredRows requires each table of written to hold exactly its rows,
// byte-identical.
func wantStoredRows(t *testing.T, path string, written map[string]map[uint64]string) {
	t.Helper()
	readEngine(t, path, func(tx *bbolt.Tx) error {
		for id, want := range written {
			got := map[uint64]string{}
			_ = tx.Bucket([]byte("app")).Bucket([]byte(id)).Bucket([]byte("r")).ForEach(func(k, v []byte) error {
				var key uint64
				for _, b := range k {
					key = key<<8 | uint64(b)
				}
				got[key] = string(v)
				return nil
			})
			if !maps.Equal(got, want) {
				t.Errorf("table %s holds %v, want %v", id, got, want)
			}
		}
		return nil
	})
}
