package bolttable_test

import (
	"errors"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// A classification case stores a file under stored, opens it under build,
// then opens it again under stored, the reverse difference; each open is
// checked against what the classification gives its difference in the
// namespace kind the case declares: a clear runs, and a step this tag
// lacks refuses with ErrUpgradeBlocked.

type outcome func(t *testing.T, path string, c contract)

// opens requires the open to succeed and record c's manifest, each table
// at generation 1 unless generations names it.
func opens(generations map[string]uint64) outcome {
	return func(t *testing.T, path string, c contract) {
		t.Helper()
		opensUnder(t, path, c)
		for _, ns := range c.namespaces {
			wantManifestOf(t, path, c, ns.id, generations)
		}
	}
}

// opensUnchanged requires the open to succeed and write nothing.
func opensUnchanged(t *testing.T, path string, c contract) {
	t.Helper()
	dir := filepath.Dir(path)
	before := snapshot(t, dir)
	opensUnder(t, path, c)
	sameTree(t, dir, before)
}

// refuses requires the open to answer what check accepts with the
// directory byte-identical.
func refuses(check func(t *testing.T, err error)) outcome {
	return func(t *testing.T, path string, c contract) {
		t.Helper()
		refusedUnchanged(t, path, c, check)
	}
}

// refusesWith is refuses over a *ContractError naming exactly tables.
func refusesWith(tables ...bolttable.Difference) outcome {
	return refusesAt(func(string) []bolttable.Difference { return tables })
}

// refusesAt is refusesWith over the differences tables answers for the
// file at path.
func refusesAt(tables func(path string) []bolttable.Difference) outcome {
	return func(t *testing.T, path string, c contract) {
		t.Helper()
		want := tables(path)
		refuses(func(t *testing.T, err error) {
			t.Helper()
			wantContractErr(t, err, want...)
		})(t, path, c)
	}
}

// blocked is refuses over the dev tag's refusal of step on table.
func blocked(step, table, declaration string) outcome {
	return refuses(wantBlockedFor(step, table, declaration))
}

type classification struct {
	before           func(t *testing.T, path string)
	forward, reverse outcome
	name             string
	stored, build    contract
	rows             map[string]string // a row's value by table ID, stored before the forward open
}

func TestClassificationTable(t *testing.T) {
	base := storedPair()
	cl := base.kind("app", true)
	created := func(c contract) contract {
		return contract{namespaces: c.namespaces, tables: append(slices.Clone(c.tables), ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})}
	}
	unique := func(revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], "by_n", revision, true)
		}
	}
	nonUniqueAt := func(revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], "by_m", revision, false)
		}
	}
	nonUnique := nonUniqueAt("i1")
	uniqueByM := func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareIndex(t, tables["app.t"], "by_m", "u1", true)
	}
	reservedByM := finding(bolttable.FindingReserved, "unique index by_m (reserved under revision u1)")
	counted := func(revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCounter(t, tables["app.t"], "rows", revision)
		}
	}
	owns := func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.t"], tables["app.u"], "owns", "c1")
	}
	removing := func(c contract, kind bolttable.RemovalKind, name, revision string) contract {
		return c.with("app.t", func(d *ctable) { d.removals = []bolttable.Removal{{Kind: kind, Name: name, Revision: revision}} })
	}
	revised := func(c contract) contract { return c.with("app.t", func(d *ctable) { d.rev = "b" }) }
	codec := finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")
	ownsDiff := finding(bolttable.FindingConstraint, "cascade [*] (revision [*])")
	uniqueDiff := finding(bolttable.FindingConstraint, "unique index [*] (revision [*])")
	reservedUnique := finding(bolttable.FindingReserved, "unique index by_n (reserved under revision u1)")
	reservedOwns := finding(bolttable.FindingReserved, "cascade owns (reserved under revision c1)")
	held := finding(bolttable.FindingReserved, "prefix 2 (held by table [*])")
	n1 := map[string]string{"app.t": `{"n":1}`}
	var cases []classification
	for _, k := range []struct {
		name string
		c    contract
	}{{"kept", base}, {"clearable on both sides", cl}} {
		c, kept := k.c, k.name == "kept"
		pick := func(keptOutcome, clearOutcome outcome) outcome {
			if kept {
				return keptOutcome
			}
			return clearOutcome
		}
		prefixAt2 := contract{namespaces: c.namespaces, tables: []ctable{c.tables[0], {ns: "app", id: "app.v", prefix: 2, rev: "a"}}}
		moved := contract{namespaces: append(slices.Clone(c.namespaces), cns{id: "app.other", clearable: !kept}), tables: []ctable{c.tables[0], {ns: "app.other", id: "app.u", prefix: 2, rev: "a"}}}
		kind := []classification{
			{
				name: "a declared table the file does not store", stored: c, build: created(c),
				forward: opens(map[string]uint64{"app.v": 2}), reverse: opensUnchanged,
			},
			{
				name: "a new table at a stored table's prefix", stored: c, build: prefixAt2,
				forward: refusesWith(diff("app", "app.v", held)), reverse: opensUnchanged,
			},
			{
				name: "a stored table the build does not declare", stored: c, build: contract{namespaces: c.namespaces, tables: c.tables[:1]},
				rows: map[string]string{"app.u": `{"n":1}`}, forward: opensUnchanged, reverse: opensUnchanged,
			},
			{
				name: "a renamed table", stored: c, build: c.with("app.t", func(d *ctable) { d.name = "renamed" }),
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "a declared prefix that differs", stored: c, build: c.with("app.t", func(d *ctable) { d.prefix = 3 }),
				forward: refusesWith(diff("app", "app.t", finding(bolttable.FindingReserved, "prefix 3 (stored prefix 1)"))), reverse: opensUnchanged,
			},
			{
				name: "a stored table declared in another namespace", stored: c, build: moved,
				forward: refusesWith(diff("app.other", "app.u", finding(bolttable.FindingReserved, "table ID app.u (held by namespace app)"))),
				reverse: opensUnchanged,
			},
			{
				name: "an unknown section scoped to the table", stored: c, build: c,
				before: func(t *testing.T, path string) {
					rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", "app.t") })
				},
				forward: refusesWith(diff("app", "app.t", finding(bolttable.FindingFeature, "section [*]"))),
				reverse: refusesWith(diff("app", "app.t", finding(bolttable.FindingFeature, "section [*]"))),
			},
			{
				name: "a value codec revision", stored: c, build: revised(c), rows: n1,
				forward: pick(refusesWith(diff("app", "app.t", codec)), clearsOne("app.t", bolttable.ClearCodec)),
				reverse: pick(opensUnchanged, clearsOne("app.t", bolttable.ClearCodec)),
			},
			{
				name: "an unknown descriptor format", stored: c, build: c, rows: n1,
				before: func(t *testing.T, path string) {
					rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.SetDescriptorFormat("app", b, "app.t", 9) })
				},
				forward: pick(refusesWith(diff("app", "app.t", finding(bolttable.FindingDescriptorFormat, "descriptor format d9"))),
					clearsOne("app.t", bolttable.ClearDescriptorFormat)),
				reverse: pick(refusesWith(diff("app", "app.t", finding(bolttable.FindingDescriptorFormat, "descriptor format d9"))), opensUnchanged),
			},
			{
				name: "a member's kind under one revision", stored: valued(c, jsonValue[count32]()), build: valued(c, jsonValue[count64]()),
				rows:    map[string]string{"app.t": `{"count":1}`},
				forward: pick(refusesWith(diff("app", "app.t", finding(bolttable.FindingMemberKind, `member "count"`))), clearsOne("app.t", bolttable.ClearMemberKind)),
				reverse: pick(opensUnchanged, clearsOne("app.t", bolttable.ClearMemberKind)),
			},
			{
				name: "a member added that no row holds", stored: c, build: valued(c, jsonValue[moreMembers]()), rows: n1,
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "a member removed that a row holds", stored: valued(c, jsonValue[moreMembers]()), build: c,
				rows: map[string]string{"app.t": `{"n":1,"extra":"e"}`},
				forward: pick(refusesAt(func(path string) []bolttable.Difference {
					return []bolttable.Difference{diff("app", "app.t", notKept(fileFingerprint(t, path, []byte("extra")), fileFingerprint(t, path, rowKey(1))))}
				}), clearsOne("app.t", bolttable.ClearDescriptor)),
				reverse: pick(opensUnchanged, opens(map[string]uint64{"app.t": 2})),
			},
			{
				name: "a stored unique index the build lacks", stored: c.declaring(unique("u1")), build: c, rows: n1,
				forward: pick(refusesWith(diff("app", "app.t", uniqueDiff)), clearsOne("app.t", bolttable.ClearConstraint)),
				reverse: pick(opensUnchanged, clearsOne("app.t", bolttable.ClearConstraint)),
			},
			{
				name: "a unique index removed by its tombstone", stored: c.declaring(unique("u1")), build: removing(c, bolttable.RemoveIndex, "by_n", "u1"), rows: n1,
				forward: opens(nil),
				reverse: pick(refusesWith(diff("app", "app.t", reservedUnique)), clearsOne("app.t", bolttable.ClearConstraint)),
			},
			{
				name: "a cascade removed by its tombstone", stored: c.declaring(owns), build: removing(c, bolttable.RemoveCascade, "owns", "c1"), rows: n1,
				forward: opens(nil),
				reverse: pick(refusesWith(diff("app", "app.t", reservedOwns)), clearsOne("app.u", bolttable.ClearConstraint)),
			},
			{
				name: "a tombstone that applies to nothing", stored: c, build: removing(c, bolttable.RemoveIndex, "by_n", "u1"),
				forward: opens(nil), reverse: opensUnchanged,
			},
			{
				name: "a unique index declared and not stored", stored: c, build: c.declaring(unique("u1")), rows: n1,
				forward: pick(blocked("the unique-index build", "app.t", "unique index by_n (revision u1)"), clearsOne("app.t", bolttable.ClearConstraint)),
				reverse: pick(opensUnchanged, clearsOne("app.t", bolttable.ClearConstraint)),
			},
			{
				name: "a cascade declared and not stored", stored: c, build: c.declaring(owns), rows: n1,
				forward: pick(opens(nil), clearsOne("app.u", bolttable.ClearConstraint)),
				reverse: pick(refusesWith(diff("app", "app.t", ownsDiff), diff("app", "app.u", ownsDiff)),
					clears(map[string]bolttable.ClearReason{"app.t": bolttable.ClearConstraint, "app.u": bolttable.ClearConstraint})),
			},
			{
				name: "a non-unique index added", stored: c, build: c.declaring(nonUnique), rows: n1,
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "a non-unique index under a new revision", stored: c.declaring(nonUnique), build: c.declaring(nonUniqueAt("i2")), rows: n1,
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "a non-unique index made unique under its name", stored: c.declaring(nonUnique), build: c.declaring(uniqueByM), rows: n1,
				forward: pick(blocked("the unique-index build", "app.t", "unique index by_m (revision u1)"), clearsOne("app.t", bolttable.ClearConstraint)),
				reverse: pick(opensUnchanged, clearsOne("app.t", bolttable.ClearConstraint)),
			},
			{
				name: "a unique index made non-unique under its name by its tombstone", stored: c.declaring(uniqueByM),
				build: removing(c.declaring(nonUnique), bolttable.RemoveIndex, "by_m", "u1"), rows: n1,
				forward: opens(nil),
				reverse: pick(refusesWith(diff("app", "app.t", reservedByM)), clearsOne("app.t", bolttable.ClearConstraint)),
			},
			{
				name: "a counter added", stored: c, build: c.declaring(counted("c1")), rows: n1,
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "a counter under a new revision", stored: c.declaring(counted("c1")), build: c.declaring(counted("c2")), rows: n1,
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "a reserved unique index declared again", stored: removing(c, bolttable.RemoveIndex, "by_n", "u1"), build: c.declaring(unique("u1")),
				forward: pick(refusesWith(diff("app", "app.t", reservedUnique)), clearsOne("app.t", bolttable.ClearConstraint)),
				reverse: pick(opensUnchanged, opens(map[string]uint64{"app.t": 2})),
			},
			{
				name:   "a reserved member declared again",
				stored: c.with("app.t", func(d *ctable) { d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}} }),
				build:  valued(c, jsonValue[holdRow]()),
				forward: pick(refusesWith(diff("app", "app.t", finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`))),
					refusesWith(diff("app", "app.t", finding(bolttable.FindingReserved,
						`member "hold" (reserved under revision a+j1): change the value revision of app.t in this release, or declare the member under a new path`)))),
				reverse: opensUnchanged,
			},
			{
				name: "the namespace kind", stored: c, build: c.kind("app", kept),
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "Silent turned on", stored: c, build: c.with("app.t", func(d *ctable) { d.o.Silent = true }),
				forward: opens(nil), reverse: opens(nil),
			},
			{
				name: "Sealed turned on", stored: c, build: c.with("app.t", func(d *ctable) { d.o.Sealed = true }), rows: n1,
				forward: opens(nil), reverse: refusesWith(diff("app", "app.t", finding(bolttable.FindingSealed, "Sealed"))),
			},
			{
				name: "a row the pass cannot parse", stored: c, build: valued(c, jsonValue[moreMembers]()), rows: map[string]string{"app.t": `{"n":`},
				forward: opens(nil), reverse: opens(nil),
			},
		}
		for _, c := range kind {
			c.name = k.name + ": " + c.name
			cases = append(cases, c)
		}
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, c.stored)
			for id, v := range c.rows {
				putStoredRow(t, path, "app", id, v)
			}
			if c.before != nil {
				c.before(t, path)
			}
			c.forward(t, path, c.build)
			c.reverse(t, path, c.stored)
		})
	}
}

// The file-level classifications: a schema name or layout this build does
// not serve, and a manifest that does not split, leave the file untouched.
func TestClassificationOfTheFile(t *testing.T) {
	base := storedPair()
	t.Run("a schema name that differs", func(t *testing.T) {
		path := createContract(t, base)
		refusedUnchanged(t, path, contract{schemaName: "other", namespaces: base.namespaces, tables: base.tables}, func(t *testing.T, err error) {
			t.Helper()
			if !errors.Is(err, bolttable.ErrFormat) {
				t.Errorf("err = %v, want ErrFormat", err)
			}
		})
	})
	t.Run("a layout above the build's", func(t *testing.T) {
		path := createContract(t, base)
		restore := bolttable.SetServedLayout(1)
		defer restore()
		refusedUnchanged(t, path, base, func(t *testing.T, err error) {
			t.Helper()
			if _, ok := errors.AsType[*bolttable.LayoutError](err); !ok || !errors.Is(err, bolttable.ErrNewerBuild) {
				t.Errorf("err = %v, want a *LayoutError matching ErrNewerBuild", err)
			}
		})
	})
	t.Run("a manifest that does not split", func(t *testing.T) {
		path := createContract(t, base)
		rewriteManifest(t, path, "app", func(b []byte) []byte { return b[:len(b)-1] })
		refusedUnchanged(t, path, base, func(t *testing.T, err error) {
			t.Helper()
			if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != bolttable.CorruptManifest {
				t.Errorf("err = %v, want a *CorruptError CorruptManifest", err)
			}
		})
	})
}

// TestBlockedRefusalNamesTheLinkedVersion opens a file whose plan needs a
// step this tag lacks, a unique index built over stored rows, under each
// build-info answer: the refusal names the bolttable version the build
// links, or this build when that is unknown.
func TestBlockedRefusalNamesTheLinkedVersion(t *testing.T) {
	const module = "github.com/cplieger/bolttable/v2"
	app := debug.Module{Path: "example.com/app", Version: "(devel)"}
	for _, c := range []struct {
		info *debug.BuildInfo
		name string
		want string
		ok   bool
	}{
		{name: "a dev tag", ok: true, want: "bolttable v2.0.0-dev.3 lacks", info: &debug.BuildInfo{
			Main: app, Deps: []*debug.Module{{Path: "example.com/other", Version: "v1.2.3"}, {Path: module, Version: "v2.0.0-dev.3"}},
		}},
		{name: "(devel)", ok: true, want: "this build of bolttable lacks", info: &debug.BuildInfo{Main: debug.Module{Path: module, Version: "(devel)"}}},
		{name: "the main module at a stamped version", ok: true, want: "this build of bolttable lacks", info: &debug.BuildInfo{Main: debug.Module{Path: module, Version: "v2.0.0-dev.5"}}},
		{name: "no build info", want: "this build of bolttable lacks"},
		{name: "a dependency replaced by a directory", ok: true, want: "this build of bolttable lacks", info: &debug.BuildInfo{
			Main: app, Deps: []*debug.Module{{Path: module, Version: "v2.0.0-dev.3", Replace: &debug.Module{Path: "../bolttable"}}},
		}},
		{name: "a dependency replaced by another version", ok: true, want: "bolttable v2.0.0-dev.4 lacks", info: &debug.BuildInfo{
			Main: app, Deps: []*debug.Module{{Path: module, Version: "v2.0.0-dev.3", Replace: &debug.Module{Path: "example.com/fork", Version: "v2.0.0-dev.4"}}},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Cleanup(bolttable.SetBuildInfo(c.info, c.ok))
			base := storedPair()
			path := createContract(t, base)
			unique := base.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
				declareIndex(t, tables["app.t"], "by_n", "u1", true)
			})
			refusedUnchanged(t, path, unique, func(t *testing.T, err error) {
				t.Helper()
				if !errors.Is(err, bolttable.ErrUpgradeBlocked) || !strings.Contains(err.Error(), c.want) {
					t.Errorf("err = %v, want ErrUpgradeBlocked naming %q", err, c.want)
				}
			})
		})
	}
}
