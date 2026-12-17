package bolttable_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// orderedKey answers a fingerprint key under which "a" fingerprints
// after "b" when reversed is true, before it otherwise.
func orderedKey(t *testing.T, reversed bool) [32]byte {
	t.Helper()
	for i := range 256 {
		k := [32]byte{byte(i)}
		if (bolttable.FingerprintUnder(k, []byte("a")) > bolttable.FingerprintUnder(k, []byte("b"))) == reversed {
			return k
		}
	}
	t.Fatal("no key of the 256 tried orders the fingerprints that way")
	return [32]byte{}
}

func TestFindingsSortByTheStoredPath(t *testing.T) {
	base := storedPair()
	for _, reversed := range []bool{false, true} {
		path := createContract(t, valued(base, jsonValue[twoPaths]()))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"b":"y","n":1}`, 3: `{"a":"x","n":3}`})
		key := orderedKey(t, reversed)
		writeEngine(t, path, func(tx *bbolt.Tx) error { return tx.Bucket(bolttable.LibraryBucket).Put([]byte("fpkey"), key[:]) })
		refusedUnchanged(t, path, base, wantContract(diff("app", "app.t",
			notKept(fileFingerprint(t, path, []byte("a")), fileFingerprint(t, path, rowKey(3))),
			notKept(fileFingerprint(t, path, []byte("b")), fileFingerprint(t, path, rowKey(1))))))
	}
}

// twoCascades declares the cascades c1 and c2 from app.t to app.u.
func twoCascades(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
	declareCascade(t, tables["app.t"], tables["app.u"], "c1", "a")
	declareCascade(t, tables["app.t"], tables["app.u"], "c2", "a")
}

// Two stored identities the build prints alike stay two findings.
func TestDistinctFindingsOfOneText(t *testing.T) {
	owns := finding(bolttable.FindingConstraint, "cascade [*] (revision [*])")
	t.Run("two undeclared cascades", func(t *testing.T) {
		path := createContract(t, storedPair().declaring(twoCascades))
		refusedUnchanged(t, path, storedPair(), wantContract(diff("app", "app.t", owns, owns), diff("app", "app.u", owns, owns)))
	})
	t.Run("two undeclared cascades a clear journals", func(t *testing.T) {
		path := createContract(t, clearable().declaring(twoCascades))
		entries, _ := openPending(t, path, clearable())
		if len(entries) != 2 {
			t.Fatalf("PendingResets = %+v, want app.t and app.u", entries)
		}
		for _, e := range entries {
			if e.Reason != bolttable.ClearConstraint || !slices.EqualFunc(e.Findings, []bolttable.Finding{owns, owns}, func(a, b bolttable.Finding) bool {
				return a.Reason == b.Reason && a.Declaration == b.Declaration
			}) {
				t.Errorf("%s's entry = %+v, want a constraint clear holding the two cascades", e.Table, e)
			}
		}
	})
	for _, v := range []struct {
		name   string
		owner  byte
		backed bool
	}{{"owner kind", 1, false}, {"backing index", 0, true}} {
		t.Run("two undeclared cascades that differ only in their "+v.name, func(t *testing.T) {
			path := createContract(t, storedPair().declaring(cascadeOwns("app.t", "app.u", "c1")))
			rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddCascadeVariant("app", b, v.owner, v.backed) })
			refusedUnchanged(t, path, storedPair(), wantContract(diff("app", "app.t", owns, owns), diff("app", "app.u", owns, owns)))
		})
	}
	t.Run("two undeclared closure members", func(t *testing.T) {
		stored := clearable()
		stored.tables = append(stored.tables, ctable{ns: "app", id: "app.x", prefix: 3, rev: "a"}, ctable{ns: "app", id: "app.y", prefix: 4, rev: "a"})
		for _, id := range []string{"app.t", "app.x", "app.y"} {
			stored = grouped(stored, id, "g")
		}
		path := createContract(t, stored)
		blocked := blockedBy("[*]", "unknown to this build")
		refusedUnchanged(t, path, grouped(revised(clearable(), "app.t", "b"), "app.t", "g"), wantContract(diff("app", "app.t",
			blocked, blocked, finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))))
	})
	t.Run("two unknown sections at one scope", func(t *testing.T) {
		path := createContract(t, storedPair())
		for _, name := range []string{"yy", "zz"} {
			rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, name, "app.t") })
		}
		section := finding(bolttable.FindingFeature, "section [*]")
		refusedUnchanged(t, path, storedPair(), wantContract(diff("app", "app.t", section, section)))
	})
}

// A stored identity is named only where the build declares it at the
// same place: a table in its namespace, a cascade in its namespace.
func TestNamesBindAtTheirPlace(t *testing.T) {
	t.Run("a prefix holder the build declares in another namespace", func(t *testing.T) {
		path := createContract(t, contract{namespaces: []cns{{id: "app"}}, tables: []ctable{{ns: "app", id: "app.h", prefix: 1}, {ns: "app", id: "app.u", prefix: 2}}})
		build := contract{
			namespaces: []cns{{id: "app"}, {id: "app.sub"}},
			tables:     []ctable{{ns: "app", id: "app.t", prefix: 1}, {ns: "app", id: "app.u", prefix: 2}, {ns: "app.sub", id: "app.h", prefix: 3}},
		}
		refusedUnchanged(t, path, build, wantContract(
			diff("app", "app.t", finding(bolttable.FindingReserved, "prefix 1 (held by table [*])")),
			diff("app.sub", "app.h", finding(bolttable.FindingReserved, "table ID app.h (held by namespace app)")),
		))
	})
	t.Run("a closure member the build declares in another namespace", func(t *testing.T) {
		stored := grouped(clearable(), "app.t", "g")
		stored.tables = append(stored.tables, ctable{ns: "app", id: "app.x", prefix: 3, rev: "a", o: bolttable.TableOptions{ClearGroup: "g"}})
		path := createContract(t, stored)
		build := grouped(revised(clearable(), "app.t", "b"), "app.t", "g")
		build.namespaces = append(build.namespaces, cns{id: "app.sub"})
		build.tables = append(build.tables, ctable{ns: "app.sub", id: "app.x", prefix: 3, rev: "a"})
		refusedUnchanged(t, path, build, wantContract(
			diff("app", "app.t", blockedBy("[*]", "unknown to this build"), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")),
			diff("app.sub", "app.x", finding(bolttable.FindingReserved, "table ID app.x (held by namespace app)")),
		))
	})
	// Following the declared child by ID would add the unrelated stored
	// app.u to app.t's clear closure.
	for _, changed := range []bool{false, true} {
		t.Run("a cascade child the build declares in another namespace, app.t changed "+strconv.FormatBool(changed), func(t *testing.T) {
			path := createContract(t, clearable())
			build := contract{
				namespaces: []cns{{id: "app", clearable: true}, {id: "app.sub", clearable: true}},
				tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app.sub", id: "app.u", prefix: 2, rev: "a"}},
			}.declaring(cascadeOwns("app.t", "app.u", "c1"))
			if changed {
				build = revised(build, "app.t", "b")
			}
			refusedUnchanged(t, path, build, wantContract(diff("app.sub", "app.u", finding(bolttable.FindingReserved, "table ID app.u (held by namespace app)"))))
		})
	}
	t.Run("a cascade the build declares between other ends of its namespace", func(t *testing.T) {
		path := createContract(t, storedPair().declaring(cascadeOwns("app.t", "app.u", "c1")))
		owns := finding(bolttable.FindingConstraint, "cascade owns (revision c1)")
		refusedUnchanged(t, path, storedPair().declaring(cascadeOwns("app.u", "app.t", "c1")), wantContract(diff("app", "app.t", owns), diff("app", "app.u", owns)))
	})
	// The child's clear follows the differing edge back to the undeclared
	// stored parent, which blocks it.
	t.Run("a cascade parent the build declares in another namespace", func(t *testing.T) {
		path := createContract(t, clearable().declaring(cascadeOwns("app.t", "app.u", "c1")))
		build := contract{
			namespaces: []cns{{id: "app", clearable: true}, {id: "app.sub", clearable: true}},
			tables:     []ctable{{ns: "app.sub", id: "app.t", prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "b"}},
		}.declaring(cascadeOwns("app.t", "app.u", "c1"))
		want := []bolttable.Difference{
			diff("app", "app.u", blockedBy("[*]", "unknown to this build"),
				finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"),
				finding(bolttable.FindingConstraint, "cascade [*] (revision [*])"),
				finding(bolttable.FindingConstraint, "cascade owns (revision c1)")),
			diff("app.sub", "app.t", finding(bolttable.FindingReserved, "table ID app.t (held by namespace app)")),
		}
		refusedUnchanged(t, path, build, wantContract(want...))
		readOnly(t, path, build, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.u"].Get(r, 1)
			wantContractErr(t, err, want...)
		})
	})
	t.Run("a stored cascade's child the build declares in another namespace", func(t *testing.T) {
		path := createContract(t, storedPair().declaring(cascadeOwns("app.t", "app.u", "c1")))
		build := contract{
			namespaces: []cns{{id: "app"}, {id: "app.sub"}},
			tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app.sub", id: "app.u", prefix: 2, rev: "a"}},
		}.declaring(cascadeOwns("app.t", "app.u", "c1"))
		want := []bolttable.Difference{
			diff("app", "app.t", finding(bolttable.FindingConstraint, "cascade owns (revision c1)")),
			diff("app.sub", "app.u", finding(bolttable.FindingReserved, "table ID app.u (held by namespace app)")),
		}
		refusedUnchanged(t, path, build, wantContract(want...))
		readOnly(t, path, build, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.t"].Get(r, 1)
			wantContractErr(t, err, want...)
		})
	})
}

// A table ID the file stores twice is a damaged manifest: under a
// namespace's ID, at the table's own manifest; in two namespaces, at the
// later of them. No build declares one ID twice.
func TestTableIDStoredTwiceIsCorrupt(t *testing.T) {
	c := contract{
		namespaces: []cns{{id: "app"}, {id: "app.s"}},
		tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "a"}, {ns: "app.s", id: "app.v", prefix: 3, rev: "a"}},
	}
	for _, tc := range []struct{ name, from, to, at string }{
		{"a table of two namespaces", "app.v", "app.t", "app.s"},
		{"a table under its own namespace's ID", "app.v", "app.s", "app.s"},
		{"a table under a later namespace's ID", "app.t", "app.s", "app"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := storedNamesFile(t, c, [2]string{tc.from, tc.to})
			refusedUnchanged(t, path, c, func(t *testing.T, err error) { wantCorruptAt(t, err, tc.at, "[*]") })
			r, err := bolttable.OpenReadOnly(t.Context(), path, c.schema(t), bolttable.ReadOptions{})
			if r != nil {
				_ = r.Close(closeContext(t))
			}
			wantCorruptAt(t, err, tc.at, "[*]")
		})
	}
}

// One stored member reservation that folds onto two build members refuses
// each of them, whichever spelling it was stored under, and two that fold
// onto one member each refuse it.
func TestOneReservationRefusesEveryFoldedMember(t *testing.T) {
	for _, reserved := range []string{"hold", "Hold"} {
		t.Run(reserved, func(t *testing.T) {
			path := createContract(t, storedPair().with("app.t", func(d *ctable) {
				d.drops = []bolttable.Dropped{{Path: bolttable.Member(reserved), Revision: "a+j1"}}
			}))
			refusedUnchanged(t, path, valued(storedPair(), jsonValue[bothHolds]()), wantContract(diff("app", "app.t",
				finding(bolttable.FindingReserved, `member "Hold" (reserved under revision a+j1)`),
				finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`))))
		})
	}
	t.Run("two reservations of one member", func(t *testing.T) {
		path := createContract(t, storedPair().with("app.t", func(d *ctable) {
			d.drops = []bolttable.Dropped{{Path: bolttable.Member("Hold"), Revision: "a+j1"}, {Path: bolttable.Member("hold"), Revision: "a+j1"}}
		}))
		held := finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1)`)
		refusedUnchanged(t, path, valued(storedPair(), jsonValue[holdRow]()), wantContract(diff("app", "app.t", held, held)))
	})
}

func TestUnknownLibraryKeyIsIgnored(t *testing.T) {
	path := createContract(t, storedPair())
	// "build" is the record earlier builds wrote; "zz-later" stands for a
	// record of a later build.
	records := map[string]string{"build": "build-a", "zz-later": "x"}
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		for k, v := range records {
			if err := tx.Bucket(bolttable.LibraryBucket).Put([]byte(k), []byte(v)); err != nil {
				return err
			}
		}
		return nil
	})
	kept := func(after string) {
		t.Helper()
		readEngine(t, path, func(tx *bbolt.Tx) error {
			for k, want := range records {
				if v := tx.Bucket(bolttable.LibraryBucket).Get([]byte(k)); string(v) != want {
					t.Errorf("the %s record reads %q after the %s, want %s", k, v, after, want)
				}
			}
			return nil
		})
	}
	grown := storedPair()
	grown.tables = append(grown.tables, ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})
	opensUnder(t, path, grown)
	wantManifestOf(t, path, grown, "app", map[string]uint64{"app.v": 2})
	kept("commit point")
	db, err := bolttable.OpenReadOnly(t.Context(), path, grown.schema(t), bolttable.ReadOptions{})
	if err != nil {
		t.Fatalf("OpenReadOnly = %v", err)
	}
	if err := db.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	kept("read-only open")
}
