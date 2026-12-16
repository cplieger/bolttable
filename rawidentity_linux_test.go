package bolttable_test

import (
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
		entries, _ := openPending(t, path, clearable(), "build-b")
		if len(entries) != 2 {
			t.Fatalf("PendingResets = %+v, want app.t and app.u", entries)
		}
		for _, e := range entries {
			if len(e.Findings) != 2 || e.Findings[0].Declaration != e.Findings[1].Declaration {
				t.Errorf("%s's findings = %+v, want the two cascades", e.Table, e.Findings)
			}
		}
	})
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
			diff("app", "app.t", blockedBy("[*]", "declared kept"), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")),
			diff("app.sub", "app.x", finding(bolttable.FindingReserved, "table ID app.x (held by namespace app)")),
		))
	})
	t.Run("a cascade the build declares between other ends of its namespace", func(t *testing.T) {
		path := createContract(t, storedPair().declaring(cascadeOwns("app.t", "app.u", "c1")))
		owns := finding(bolttable.FindingConstraint, "cascade owns (revision c1)")
		refusedUnchanged(t, path, storedPair().declaring(cascadeOwns("app.u", "app.t", "c1")), wantContract(diff("app", "app.t", owns), diff("app", "app.u", owns)))
	})
}

// A library record this build does not know, such as one a later or an
// earlier build wrote, is ignored and kept: the open never refuses it.
func TestUnknownLibraryKeyIsIgnored(t *testing.T) {
	path := createContract(t, storedPair())
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket(bolttable.LibraryBucket).Put([]byte("zz-later"), []byte("x"))
	})
	grown := storedPair()
	grown.tables = append(grown.tables, ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})
	opensUnder(t, path, grown, "build-b")
	db, err := bolttable.OpenReadOnly(t.Context(), path, grown.schema(t), bolttable.ReadOptions{})
	if err != nil {
		t.Fatalf("OpenReadOnly = %v", err)
	}
	if err := db.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	readEngine(t, path, func(tx *bbolt.Tx) error {
		if v := tx.Bucket(bolttable.LibraryBucket).Get([]byte("zz-later")); string(v) != "x" {
			t.Errorf("the unknown record reads %q after the opens, want x", v)
		}
		return nil
	})
}
