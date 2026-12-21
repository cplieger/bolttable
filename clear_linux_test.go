package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/internal/seam"
	"go.etcd.io/bbolt"
)

// storedAsKept is the clear-blocked finding of a table the build declares
// clearable and the file stores as kept.
func storedAsKept() bolttable.Finding {
	return finding(bolttable.FindingClearBlocked, "stored as kept: open this file once with a release that declares the namespace "+
		"clearable with the stored codecs, then this release")
}

// blockedBy is a candidate's clear-blocked finding naming the closure
// member id that blocks its clear, and why.
func blockedBy(id, why string) bolttable.Finding {
	return finding(bolttable.FindingClearBlocked, "table "+id+": "+why)
}

// tableHalf is the table generation a Generation carries, its last 8
// bytes.
func tableHalf(g bolttable.Generation) uint64 { return binary.BigEndian.Uint64(g[16:]) }

// openUnder's DB closes when the test ends.
func openUnder(t *testing.T, path string, c contract) (*bolttable.DB, map[string]*bolttable.Table[uint64, row]) {
	t.Helper()
	s, all := c.declare(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app"})
	closeAtEnd(t, wantStore(t, db, err))
	rows := map[string]*bolttable.Table[uint64, row]{}
	for id, tb := range all {
		if rt, ok := tb.(*bolttable.Table[uint64, row]); ok {
			rows[id] = rt
		}
	}
	return db, rows
}

// pendingOf answers db's pending journal entries.
func pendingOf(t *testing.T, db *bolttable.DB) []bolttable.JournalEntry {
	t.Helper()
	var entries []bolttable.JournalEntry
	view(t, db, func(r *bolttable.ReadTx) {
		var err error
		if entries, err = r.PendingResets(); err != nil {
			t.Fatalf("PendingResets: %v", err)
		}
	})
	return entries
}

// openPending reads once the open's retired deletion has finished, and
// closes the open before it returns.
func openPending(t *testing.T, path string, c contract) ([]bolttable.JournalEntry, [16]byte) {
	t.Helper()
	db, err := bolttable.Open(t.Context(), path, c.schema(t), bolttable.Options{Name: "app"})
	closeAtEnd(t, wantStore(t, db, err))
	if err := join(t, "the retired area's deletion", bolttable.WaitRetiredDeletion, db); err != nil {
		t.Fatalf("the retired area's deletion: %v", err)
	}
	entries, epoch := pendingOf(t, db), db.Epoch()
	closeDB(t, db)
	return entries, epoch
}

// newestClear answers the entries of the newest clear among entries, the
// ones at the highest table generation, by table ID.
func newestClear(entries []bolttable.JournalEntry) map[string]bolttable.JournalEntry {
	var top uint64
	for _, e := range entries {
		top = max(top, tableHalf(e.Generation))
	}
	out := map[string]bolttable.JournalEntry{}
	for _, e := range entries {
		if tableHalf(e.Generation) == top {
			out[e.Table] = e
		}
	}
	return out
}

// clears requires the open to succeed with a clear of exactly the tables
// want names, each with its reason, every one of them left with no row.
func clears(want map[string]bolttable.ClearReason) outcome {
	return func(t *testing.T, path string, c contract) {
		t.Helper()
		entries, _ := openPending(t, path, c)
		got := newestClear(entries)
		if !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))) {
			t.Fatalf("the newest clear wrote entries for %v, want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
		}
		for id, r := range want {
			if got[id].Reason != r {
				t.Errorf("%s's entry has reason %q, want %q", id, got[id].Reason, r)
			}
			if n := storedRowCount(t, path, got[id].Namespace, id); n != 0 {
				t.Errorf("%s holds %d rows after its clear", id, n)
			}
		}
	}
}

// clearsOne is clears of table id alone.
func clearsOne(id string, r bolttable.ClearReason) outcome {
	return clears(map[string]bolttable.ClearReason{id: r})
}

// storedRowCount counts the rows table id of namespace ns stores.
func storedRowCount(t *testing.T, path, ns, id string) int {
	t.Helper()
	n := 0
	readEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r")).ForEach(func(_, _ []byte) error {
			n++
			return nil
		})
	})
	return n
}

// fileGeneration answers the file-wide generation record.
func fileGeneration(t *testing.T, path string) uint64 {
	t.Helper()
	var g uint64
	readEngine(t, path, func(tx *bbolt.Tx) error {
		g = binary.BigEndian.Uint64(tx.Bucket(bolttable.LibraryBucket).Get([]byte("generation")))
		return nil
	})
	return g
}

// rowsBytes lists every key and value of table id's rows bucket in
// namespace ns.
func rowsBytes(t *testing.T, path, ns, id string) []string {
	t.Helper()
	var out []string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		return tx.Bucket([]byte(ns)).Bucket([]byte(id)).Bucket([]byte("r")).ForEach(func(k, v []byte) error {
			out = append(out, string(k)+"="+string(v))
			return nil
		})
	})
	return out
}

// clearable is storedPair with namespace app clearable.
func clearable() contract { return storedPair().kind("app", true) }

func revised(c contract, id, rev string) contract {
	return c.with(id, func(d *ctable) { d.rev = rev })
}

func uniqueByN(revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
	return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareIndex(t, tables["app.t"], "by_n", revision, true)
	}
}

func cascadeOwns(parent, child, revision string) func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
	return func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables[parent], tables[child], "owns", revision)
	}
}

func grouped(c contract, id, group string) contract {
	return c.with(id, func(d *ctable) { d.o.ClearGroup = group })
}

func init() {
	sentinels = append(sentinels, sentinelRow{"ErrUpgradePending", bolttable.ErrUpgradePending, "", refused})
}

// TestReadOnlyOpenServesStoredFile pins a read-only open's clear arms and
// its arm for an index a writable open builds.
func TestReadOnlyOpenServesStoredFile(t *testing.T) {
	cl := clearable()
	pending := func(t *testing.T, err error, what string) {
		t.Helper()
		if !errors.Is(err, bolttable.ErrUpgradePending) {
			t.Errorf("%s = %v, want ErrUpgradePending", what, err)
		}
		if _, ok := errors.AsType[*bolttable.ContractError](err); ok {
			t.Errorf("%s = %v, want no *ContractError", what, err)
		}
	}
	t.Run("a table pending a clear", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		readOnly(t, path, revised(cl, "app.t", "b"), func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.t"].Get(r, 1)
			pending(t, err, "Get")
			pending(t, tables["app.t"].Scan(r, bolttable.Range{}, func(uint64, *row) (bool, error) { return true, nil }), "Scan")
			if _, found, err := tables["app.u"].Get(r, 1); err != nil || found {
				t.Errorf("Get of the matching table = %v, %v, want (false, nil)", found, err)
			}
		})
	})
	for _, stray := range []bool{false, true} {
		name := "an index a writable open builds"
		if stray {
			name += ", a bucket standing at its name"
		}
		t.Run(name, func(t *testing.T) { pendingIndex(t, stray, pending) })
	}
	t.Run("an index and a counter a writable open rebuilds", func(t *testing.T) {
		var stored, built rebuildSide
		path := createContract(t, stored.declaring(storedPair(), "i1", "c1", 1, nil))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		readOnly(t, path, built.declaring(storedPair(), "i2", "c2", 2, nil), func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			if _, found, err := tables["app.t"].Get(r, 1); err != nil || !found {
				t.Errorf("Get of the table they are built over = %v, %v, want its row", found, err)
			}
			pending(t, built.ix.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { return true, nil }), "Index.Scan")
			_, err := built.count.Total(r)
			pending(t, err, "Total")
		})
	})
	t.Run("a counter a writable open adds", func(t *testing.T) {
		var built rebuildSide
		path := createContract(t, storedPair())
		readOnly(t, path, built.declaring(storedPair(), "", "c1", 1, nil), func(r *bolttable.ReadTx, _ map[string]*bolttable.Table[uint64, row]) {
			_, err := built.count.Total(r)
			pending(t, err, "Total")
		})
	})
	t.Run("a cascade walk to a child whose other structures a writable open builds", func(t *testing.T) {
		var owns *bolttable.Cascade
		cascaded := func(child func(t *testing.T, tb *bolttable.Table[uint64, row])) contract {
			return storedPair().declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
				prefix := func(k uint64) []byte { return binary.BigEndian.AppendUint64(nil, k) }
				var err error
				if owns, err = bolttable.DefineCascadePrefix(tables["app.t"], tables["app.u"], "owns", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c1"}); err != nil {
					t.Fatal(err)
				}
				if child != nil {
					child(t, tables["app.u"])
				}
			})
		}
		path := createContract(t, cascaded(nil))
		putRows(t, path, "app", "app.u", map[uint64]string{1: `{"n":1}`})
		build := cascaded(func(t *testing.T, tb *bolttable.Table[uint64, row]) {
			declareIndex(t, tb, "by_m", "i1", false)
			declareCounter(t, tb, "rows", "c1")
		})
		readOnly(t, path, build, func(r *bolttable.ReadTx, _ map[string]*bolttable.Table[uint64, row]) {
			child := binary.BigEndian.AppendUint64(nil, 1)
			if keys, err := seam.CascadeChildren(r, owns, child); err != nil || len(keys) != 1 || !bytes.Equal(keys[0], child) {
				t.Errorf("CascadeChildren = %x, %v, want the one child %x", keys, err, child)
			}
		})
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			return tx.Bucket([]byte("app")).Bucket([]byte("app.u")).DeleteBucket([]byte("r"))
		})
		readOnly(t, path, cascaded(nil), func(r *bolttable.ReadTx, _ map[string]*bolttable.Table[uint64, row]) {
			_, err := seam.CascadeChildren(r, owns, binary.BigEndian.AppendUint64(nil, 1))
			if ce, ok := errors.AsType[*bolttable.CorruptError](err); !ok || ce.What != bolttable.CorruptMissing || ce.Table != "app.u" {
				t.Errorf("CascadeChildren over a child with no rows bucket = %v, want a CorruptMissing naming app.u", err)
			}
		})
	})
	t.Run("a member a row holds, on a table clearable on both sides", func(t *testing.T) {
		path := createContract(t, valued(cl, jsonValue[moreMembers]()))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1,"extra":"e"}`})
		readOnly(t, path, cl, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.t"].Get(r, 1)
			pending(t, err, "Get")
		})
	})
	t.Run("a clear closure that blocks", func(t *testing.T) {
		stored := contract{
			namespaces: []cns{{id: "app", clearable: true}, {id: "app.k"}},
			tables:     []ctable{{ns: "app.k", id: "app.p", prefix: 1, rev: "a"}, {ns: "app", id: "app.t", prefix: 2, rev: "a"}},
		}
		path := createContract(t, stored.declaring(cascadeOwns("app.p", "app.t", "c1")))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		build := revised(stored, "app.t", "b")
		dir := filepath.Dir(path)
		before := snapshot(t, dir)
		refusal, ok := errors.AsType[*bolttable.ContractError](openContract(t, path, build))
		sameTree(t, dir, before)
		if !ok {
			t.Fatal("the writable open did not refuse with a *ContractError")
		}
		var want bolttable.Difference
		for _, d := range refusal.Differences {
			if d.Table == "app.t" {
				want = d
			}
		}
		var reasons []bolttable.FindingReason
		for _, f := range want.Findings {
			reasons = append(reasons, f.Reason)
		}
		for _, r := range []bolttable.FindingReason{bolttable.FindingCodec, bolttable.FindingConstraint, bolttable.FindingClearBlocked} {
			if !slices.Contains(reasons, r) {
				t.Errorf("the writable open's app.t findings %v lack %q", reasons, r)
			}
		}
		readOnly(t, path, build, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
			_, _, err := tables["app.t"].Get(r, 1)
			if errors.Is(err, bolttable.ErrUpgradePending) {
				t.Errorf("Get = %v, want no ErrUpgradePending", err)
			}
			wantContractErr(t, err, refusal.Differences...)
		})
	})
}

func TestClearNeedsBothSides(t *testing.T) {
	items := func(clearable bool, def valueDef) contract {
		return valued(storedPair().kind("app", clearable), def)
	}
	t.Run("stored as kept", func(t *testing.T) {
		path := createContract(t, items(true, jsonValue[row]()))
		withTable(t, path, items(false, jsonValue[moreMembers]()), "app.t", func(db *bolttable.DB, tb *bolttable.Table[uint64, moreMembers]) {
			putIn(t, db, tb, 1, &moreMembers{N: 1, Extra: "e"})
		})
		before := rowsBytes(t, path, "app", "app.t")
		refusesAt(func(path string) []bolttable.Difference {
			return []bolttable.Difference{diff("app", "app.t", storedAsKept(), notKept(fileFingerprint(t, path, []byte("extra")), fileFingerprint(t, path, rowKey(1))))}
		})(t, path, items(true, jsonValue[row]()))
		if after := rowsBytes(t, path, "app", "app.t"); !slices.Equal(before, after) {
			t.Errorf("the rows changed: %q, were %q", after, before)
		}
	})
	t.Run("declared kept", func(t *testing.T) {
		path := createContract(t, items(true, jsonValue[moreMembers]()))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1,"extra":"e"}`})
		refusesAt(func(path string) []bolttable.Difference {
			return []bolttable.Difference{diff("app", "app.t",
				finding(bolttable.FindingClearBlocked, "declared kept"), notKept(fileFingerprint(t, path, []byte("extra")), fileFingerprint(t, path, rowKey(1))))}
		})(t, path, items(false, jsonValue[row]()))
	})
}

func TestClearTriggers(t *testing.T) {
	cl := clearable()
	n1 := map[uint64]string{1: `{"n":1}`}
	for _, c := range []struct {
		before        func(t *testing.T, path string)
		rows          map[uint64]string
		stored, build contract
		name          string
		reason        bolttable.ClearReason
		findings      []bolttable.Finding
	}{
		{
			name: "codec", stored: cl, build: revised(cl, "app.t", "b"), rows: n1, reason: bolttable.ClearCodec,
			findings: []bolttable.Finding{finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")},
		},
		{
			name: "descriptor format", stored: cl, build: cl, rows: n1, reason: bolttable.ClearDescriptorFormat,
			before: func(t *testing.T, path string) {
				rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.SetDescriptorFormat("app", b, "app.t", 9) })
			},
			findings: []bolttable.Finding{finding(bolttable.FindingDescriptorFormat, "descriptor format d9")},
		},
		{
			name: "member kind", stored: valued(cl, jsonValue[count32]()), build: valued(cl, jsonValue[count64]()),
			rows: map[uint64]string{1: `{"count":1}`}, reason: bolttable.ClearMemberKind,
			findings: []bolttable.Finding{finding(bolttable.FindingMemberKind, `member "count"`)},
		},
		{
			name: "constraint", stored: cl.declaring(uniqueByN("u1")), build: cl, rows: n1, reason: bolttable.ClearConstraint,
			findings: []bolttable.Finding{finding(bolttable.FindingConstraint, "unique index [*] (revision [*])")},
		},
		{
			name: "descriptor", stored: valued(cl, jsonValue[moreMembers]()), build: cl,
			rows: map[uint64]string{1: `{"n":1,"extra":"e"}`}, reason: bolttable.ClearDescriptor,
		},
		{
			name: "codec and constraint", stored: cl.declaring(uniqueByN("u1")), build: revised(cl, "app.t", "b"), rows: n1, reason: bolttable.ClearCodec,
			findings: []bolttable.Finding{
				finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"),
				finding(bolttable.FindingConstraint, "unique index [*] (revision [*])"),
			},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, c.stored)
			putRows(t, path, "app", "app.t", c.rows)
			if c.before != nil {
				c.before(t, path)
			}
			want := c.findings
			if c.reason == bolttable.ClearDescriptor {
				want = []bolttable.Finding{notKept(fileFingerprint(t, path, []byte("extra")), fileFingerprint(t, path, rowKey(1)))}
			}
			entries, _ := openPending(t, path, c.build)
			if len(entries) != 1 {
				t.Fatalf("PendingResets = %+v, want one entry", entries)
			}
			e := entries[0]
			if e.Namespace != "app" || e.Table != "app.t" || e.Reason != c.reason || e.Cause != "" {
				t.Errorf("entry = %+v, want app.t with reason %q and no cause", e, c.reason)
			}
			if !slices.EqualFunc(e.Findings, want, func(a, b bolttable.Finding) bool {
				return a.Reason == b.Reason && a.Declaration == b.Declaration && slices.Equal(a.Keys, b.Keys)
			}) {
				t.Errorf("Findings = %+v, want %+v", e.Findings, want)
			}
			if n := storedRowCount(t, path, "app", "app.t"); n != 0 {
				t.Errorf("app.t holds %d rows after its clear", n)
			}
			wantManifestOf(t, path, c.build, "app", map[string]uint64{"app.t": 2})
		})
	}
}

func TestClearGeneration(t *testing.T) {
	cl := grouped(grouped(clearable(), "app.t", "app.g"), "app.u", "app.g")
	cl.tables = append(cl.tables, ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"})
	path := createContract(t, cl)
	if g := fileGeneration(t, path); g != 1 {
		t.Fatalf("a new file's generation record is %d, want 1", g)
	}
	for i, rev := range []string{"b", "c"} {
		want := uint64(i + 2)
		build := revised(cl, "app.t", rev)
		entries, epoch := openPending(t, path, build)
		got := newestClear(entries)
		for _, id := range []string{"app.t", "app.u"} {
			e, ok := got[id]
			switch {
			case !ok:
				t.Errorf("clear %d wrote no entry for %s", i+1, id)
			case tableHalf(e.Generation) != want:
				t.Errorf("clear %d gave %s table generation %d, want %d", i+1, id, tableHalf(e.Generation), want)
			case [16]byte(e.Generation[:16]) != epoch:
				t.Errorf("clear %d's %s entry carries epoch %x, want the open's %x", i+1, id, e.Generation[:16], epoch)
			}
		}
		if g := fileGeneration(t, path); g != want {
			t.Errorf("after clear %d the generation record is %d, want %d", i+1, g, want)
		}
		wantManifestOf(t, path, build, "app", map[string]uint64{"app.t": want, "app.u": want})
		db, tables := openUnder(t, path, build)
		wantTableGenerations(t, db, tables, map[string]uint64{"app.t": want, "app.u": want, "app.v": 1})
		closeDB(t, db)
	}
	build := revised(cl, "app.t", "c")
	db, tables := openUnder(t, path, build)
	if err := clearIn(t, db, tables["app.t"], ackAll); err != nil {
		t.Fatalf("the Tx.Clear: %v", err)
	}
	wantTableGenerations(t, db, tables, map[string]uint64{"app.t": 4, "app.u": 4, "app.v": 1})
	closeDB(t, db)
	if g := fileGeneration(t, path); g != 4 {
		t.Errorf("after the Tx.Clear the generation record is %d, want 4", g)
	}
	wantManifestOf(t, path, build, "app", map[string]uint64{"app.t": 4, "app.u": 4})
}

// wantTableGenerations requires TableGeneration of each table of db named
// in want to answer db's epoch and the table generation want gives it.
func wantTableGenerations(t *testing.T, db *bolttable.DB, tables map[string]*bolttable.Table[uint64, row], want map[string]uint64) {
	t.Helper()
	view(t, db, func(r *bolttable.ReadTx) {
		for _, id := range slices.Sorted(maps.Keys(want)) {
			if g, err := r.TableGeneration(tables[id]); err != nil || g != genOf(db.Epoch(), want[id]) {
				t.Errorf("TableGeneration(%s) = %x, %v; want the open's epoch and table generation %d", id, g, err, want[id])
			}
		}
	})
}

// clearIn runs one Update of db that binds an Op, clears tb with Tx.Clear,
// then runs then, and answers the Update's error.
func clearIn(t *testing.T, db *bolttable.DB, tb *bolttable.Table[uint64, row], then func(tx *bolttable.Tx) error) error {
	t.Helper()
	return db.Update(t.Context(), func(tx *bolttable.Tx) error {
		if err := bind(tx, time.Now()); err != nil {
			return err
		}
		if err := tx.Clear(tb); err != nil {
			return err
		}
		return then(tx)
	})
}

func TestClearClosureIsUnion(t *testing.T) {
	t.Run("a stored group the build moved", func(t *testing.T) {
		cl := clearable()
		cl.tables = append(cl.tables, ctable{ns: "app", id: "app.v", prefix: 3, rev: "a"}, ctable{ns: "app", id: "app.w", prefix: 4, rev: "a"})
		stored := grouped(grouped(grouped(cl, "app.t", "app.g1"), "app.v", "app.g1"), "app.w", "app.g2")
		build := revised(grouped(stored, "app.t", "app.g2"), "app.t", "b")
		path := createContract(t, stored)
		for _, id := range []string{"app.t", "app.v", "app.w"} {
			putRows(t, path, "app", id, map[uint64]string{1: `{"n":1}`})
		}
		entries, _ := openPending(t, path, build)
		got := newestClear(entries)
		for id, want := range map[string]bolttable.ClearReason{"app.t": bolttable.ClearCodec, "app.v": bolttable.ClearGrouped, "app.w": bolttable.ClearGrouped} {
			if got[id].Reason != want {
				t.Errorf("%s's entry = %+v, want reason %q", id, got[id], want)
			}
		}
		for _, id := range []string{"app.v", "app.w"} {
			if got[id].Cause != "app.t" {
				t.Errorf("%s's cause = %q, want app.t", id, got[id].Cause)
			}
		}
		if _, ok := got["app.u"]; ok {
			t.Error("app.u, outside every closure, was cleared")
		}
	})
	t.Run("a stored cascade the build lacks reaches a kept table", func(t *testing.T) {
		stored := contract{
			namespaces: []cns{{id: "app", clearable: true}, {id: "app.k"}},
			tables:     []ctable{{ns: "app.k", id: "app.p", prefix: 1, rev: "a"}, {ns: "app", id: "app.t", prefix: 2, rev: "a"}},
		}
		path := createContract(t, stored.declaring(cascadeOwns("app.p", "app.t", "c1")))
		putRows(t, path, "app.k", "app.p", map[uint64]string{1: `{"n":1}`})
		owns := finding(bolttable.FindingConstraint, "cascade [*] (revision [*])")
		refusedUnchanged(t, path, revised(stored, "app.t", "b"), wantContract(
			diff("app", "app.t", blockedBy("app.p", "stored as kept"), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"), owns),
			diff("app.k", "app.p", owns),
		))
	})
}

func TestClearOfAMissingTableBucketRefuses(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	writeEngine(t, path, func(tx *bbolt.Tx) error { return tx.Bucket([]byte("app")).DeleteBucket([]byte("app.t")) })
	refusedUnchanged(t, path, revised(cl, "app.t", "b"), func(t *testing.T, err error) {
		ce, ok := errors.AsType[*bolttable.CorruptError](err)
		if !ok || ce.What != bolttable.CorruptManifest || ce.Namespace != "app" || ce.Table != "app.t" {
			t.Errorf("a clearing open of a file missing app.t's bucket = %v, want CorruptManifest naming app.t", err)
		}
	})
}

func TestClearClosureMerged(t *testing.T) {
	cl := clearable()
	cl.tables = []ctable{{ns: "app", id: "app.a", prefix: 1, rev: "a"}, {ns: "app", id: "app.b", prefix: 2, rev: "a"}, {ns: "app", id: "app.m", prefix: 3, rev: "a"}}
	cl = cl.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		declareCascade(t, tables["app.a"], tables["app.m"], "a_m", "c1")
		declareCascade(t, tables["app.b"], tables["app.m"], "b_m", "c1")
	})
	build := revised(revised(cl, "app.a", "b"), "app.b", "b")
	t.Run("clear together", func(t *testing.T) {
		path := createContract(t, cl)
		for _, id := range []string{"app.a", "app.b", "app.m"} {
			putRows(t, path, "app", id, map[uint64]string{1: `{"n":1}`})
		}
		entries, _ := openPending(t, path, build)
		got := newestClear(entries)
		if got["app.a"].Reason != bolttable.ClearCodec || got["app.b"].Reason != bolttable.ClearCodec ||
			got["app.m"].Reason != bolttable.ClearCascade || got["app.m"].Cause != "app.a" {
			t.Errorf("the merged clear wrote %+v, want app.a and app.b codec and app.m cascade from app.a", got)
		}
		if len(entries) != 3 {
			t.Errorf("PendingResets holds %d entries, want 3", len(entries))
		}
	})
	t.Run("each member's cause is the first candidate reaching it", func(t *testing.T) {
		cl := clearable()
		cl.tables = []ctable{{ns: "app", id: "app.a", prefix: 1, rev: "a"}, {ns: "app", id: "app.b", prefix: 2, rev: "a"}, {ns: "app", id: "app.m", prefix: 3, rev: "a"}, {ns: "app", id: "app.n", prefix: 4, rev: "a"}}
		cl = cl.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCascade(t, tables["app.a"], tables["app.m"], "a_m", "c1")
			declareCascade(t, tables["app.b"], tables["app.m"], "b_m", "c1")
			declareCascade(t, tables["app.b"], tables["app.n"], "b_n", "c1")
		})
		path := createContract(t, cl)
		for _, id := range []string{"app.a", "app.b", "app.m", "app.n"} {
			putRows(t, path, "app", id, map[uint64]string{1: `{"n":1}`})
		}
		entries, _ := openPending(t, path, revised(revised(cl, "app.a", "b"), "app.b", "b"))
		got := newestClear(entries)
		for id, want := range map[string]string{"app.m": "app.a", "app.n": "app.b"} {
			if got[id].Reason != bolttable.ClearCascade || got[id].Cause != want {
				t.Errorf("%s's entry = %+v, want a cascade caused by %s", id, got[id], want)
			}
		}
	})
	t.Run("one block stops both", func(t *testing.T) {
		path := createContract(t, cl)
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", "app.m") })
		codec := finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")
		refusedUnchanged(t, path, build, wantContract(
			diff("app", "app.a", blockedBy("app.m", "feature finding"), codec),
			diff("app", "app.b", blockedBy("app.m", "feature finding"), codec),
			diff("app", "app.m", finding(bolttable.FindingFeature, "section [*]")),
		))
	})
}

func TestClearBlockedByUnresolvedMember(t *testing.T) {
	codec := finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")
	t.Run("a feature finding on a group member", func(t *testing.T) {
		stored := grouped(grouped(clearable(), "app.t", "app.g"), "app.u", "app.g")
		path := createContract(t, stored)
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, "zz", "app.u") })
		refusedUnchanged(t, path, revised(stored, "app.t", "b"), wantContract(
			diff("app", "app.t", blockedBy("app.u", "feature finding"), codec),
			diff("app", "app.u", finding(bolttable.FindingFeature, "section [*]")),
		))
	})
	t.Run("an unknown table reached by a stored cascade", func(t *testing.T) {
		stored := clearable().declaring(cascadeOwns("app.t", "app.u", "c1"))
		path := createContract(t, stored)
		build := revised(contract{namespaces: stored.namespaces, tables: stored.tables[:1]}, "app.t", "b")
		refusedUnchanged(t, path, build, wantContract(
			diff("app", "app.t", blockedBy("[*]", "unknown to this build"), codec, finding(bolttable.FindingConstraint, "cascade [*] (revision [*])")),
		))
	})
}

func TestClearDoesNotDropStoredConstraint(t *testing.T) {
	cl := clearable()
	a, b := cl.declaring(uniqueByN("u1")), cl.declaring(uniqueByN("u2"))
	rows := map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`}
	t.Run("forward", func(t *testing.T) {
		path := createContract(t, a)
		putRows(t, path, "app", "app.t", rows)
		clearsOne("app.t", bolttable.ClearConstraint)(t, path, b)
		wantManifestOf(t, path, b, "app", map[string]uint64{"app.t": 2})
	})
	t.Run("rollback", func(t *testing.T) {
		path := createContract(t, a)
		putRows(t, path, "app", "app.t", rows)
		clearsOne("app.t", bolttable.ClearConstraint)(t, path, b)
		clearsOne("app.t", bolttable.ClearConstraint)(t, path, a)
		wantManifestOf(t, path, a, "app", map[string]uint64{"app.t": 3})
		db, tables := openUnder(t, path, a)
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tables["app.t"].Put(tx, 1, &row{N: 5}) }); err != nil {
			t.Fatalf("the first Put: %v", err)
		}
		err := db.Update(t.Context(), func(tx *bolttable.Tx) error { return tables["app.t"].Put(tx, 2, &row{N: 5}) })
		if _, ok := errors.AsType[*bolttable.ConflictError](err); !ok {
			t.Errorf("the second Put = %v, want a *ConflictError", err)
		}
	})
	t.Run("residual", func(t *testing.T) {
		path := createContract(t, a)
		putRows(t, path, "app", "app.t", rows)
		clearsOne("app.t", bolttable.ClearConstraint)(t, path, cl)
		wantManifestOf(t, path, cl, "app", map[string]uint64{"app.t": 2})
		clearsOne("app.t", bolttable.ClearConstraint)(t, path, a)
		wantManifestOf(t, path, a, "app", map[string]uint64{"app.t": 3})
	})
	t.Run("kept-endpoint", func(t *testing.T) {
		stored := contract{
			namespaces: []cns{{id: "app", clearable: true}, {id: "app.k"}},
			tables:     []ctable{{ns: "app.k", id: "app.p", prefix: 1, rev: "a"}, {ns: "app", id: "app.t", prefix: 2, rev: "a"}},
		}
		path := createContract(t, stored.declaring(cascadeOwns("app.p", "app.t", "c1")))
		putRows(t, path, "app.k", "app.p", map[uint64]string{1: `{"n":1}`})
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		owns := finding(bolttable.FindingConstraint, "cascade [*] (revision [*])")
		refusedUnchanged(t, path, stored, wantContract(
			diff("app", "app.t", blockedBy("app.p", "stored as kept"), owns),
			diff("app.k", "app.p", owns),
		))
	})
}

func TestClearKeepsReservations(t *testing.T) {
	removing := func(c contract) contract {
		return c.with("app.t", func(d *ctable) {
			d.removals = []bolttable.Removal{{Kind: bolttable.RemoveIndex, Name: "by_n", Revision: "u1"}}
		})
	}
	cl := clearable()
	for _, c := range []struct {
		name  string
		next  contract
		clear func(t *testing.T, path string, next contract)
	}{
		{"at open", revised(cl, "app.t", "b"), func(t *testing.T, path string, next contract) {
			clearsOne("app.t", bolttable.ClearCodec)(t, path, next)
		}},
		{"through Tx.Clear", cl, func(t *testing.T, path string, next contract) {
			db, tables := openUnder(t, path, next)
			if err := clearIn(t, db, tables["app.t"], ackAll); err != nil {
				t.Fatalf("the Tx.Clear: %v", err)
			}
			closeDB(t, db)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := createContract(t, removing(cl))
			putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
			c.clear(t, path, c.next)
			wantManifestOf(t, path, removing(c.next), "app", map[string]uint64{"app.t": 2})
			a := c.next.declaring(uniqueByN("u1"))
			clearsOne("app.t", bolttable.ClearConstraint)(t, path, a)
			wantManifestOf(t, path, a, "app", map[string]uint64{"app.t": 3})
		})
	}
}

// The two builds of TestClearRemovesRedeclaredReservation's member case.
type (
	heldCount struct {
		Hold  string `json:"hold"`
		Count int32  `json:"count"`
	}
	wideCount struct {
		Count int64 `json:"count"`
	}
)

func TestClearRemovesRedeclaredReservation(t *testing.T) {
	cl := clearable()
	b := valued(cl, jsonValue[wideCount]()).with("app.t", func(d *ctable) {
		d.drops = []bolttable.Dropped{{Path: bolttable.Member("hold"), Revision: "a+j1"}}
	})
	path := createContract(t, b)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"count":1}`})
	refusedUnchanged(t, path, valued(cl, jsonValue[heldCount]()), wantContract(diff("app", "app.t",
		blockedBy("app.t", "reserved finding"),
		finding(bolttable.FindingMemberKind, `member "count"`),
		finding(bolttable.FindingReserved, `member "hold" (reserved under revision a+j1): change the value revision of app.t in this release, or declare the member under a new path`),
	)))
}

func TestClearKeepsSequence(t *testing.T) {
	cl := clearable()
	build := revised(cl, "app.t", "b")
	t.Run("at open", func(t *testing.T) {
		path := issueIDsTo91(t, cl)
		clearsOne("app.t", bolttable.ClearCodec)(t, path, build)
		wantNextIDAbove91(t, path, build)
	})
	t.Run("through Tx.Clear", func(t *testing.T) {
		path := issueIDsTo91(t, cl)
		db, tables := openUnder(t, path, cl)
		if err := clearIn(t, db, tables["app.t"], ackAll); err != nil {
			t.Fatalf("the Tx.Clear: %v", err)
		}
		closeDB(t, db)
		wantNextIDAbove91(t, path, cl)
	})
}

// issueIDsTo91 creates a store under c whose app.t issued IDs 1 to 3 and
// 91, wrote rows 1 to 3 and 90 and deleted row 91, the last ID issued
// after the high-water record was written.
func issueIDsTo91(t *testing.T, cl contract) string {
	t.Helper()
	path := createContract(t, cl)
	db, tables := openUnder(t, path, cl)
	tb := tables["app.t"]
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for range 3 {
			id, err := tb.NextID(tx)
			if err != nil {
				return err
			}
			if err := tb.Put(tx, id, &row{N: int(id)}); err != nil {
				return err
			}
		}
		if err := tb.Put(tx, 90, &row{N: 90}); err != nil {
			return err
		}
		id, err := tb.NextID(tx)
		if err == nil {
			_, err = tb.Delete(tx, id)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	closeDB(t, db)
	return path
}

// wantNextIDAbove91 requires app.t's NextID, opened under build, to answer
// above 91.
func wantNextIDAbove91(t *testing.T, path string, build contract) {
	t.Helper()
	db, tables := openUnder(t, path, build)
	var next uint64
	if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
		var err error
		next, err = tables["app.t"].NextID(tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if next <= 91 {
		t.Errorf("NextID after the clear = %d, want above 91, every ID the table held", next)
	}
}

func TestClearNeverReadsRows(t *testing.T) {
	calls := 0
	counting := func(c contract) contract {
		return c.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			if _, err := bolttable.DefineIndex(tables["app.t"], "by_n", bolttable.IndexOptions{Revision: "i1"}, func(k uint64, v *row) ([]bolttable.Entry, error) {
				calls++
				return rowEntries(k, v)
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
	cl := clearable()
	path := createContract(t, counting(cl))
	putRows(t, path, "app", "app.t", map[uint64]string{1: "not json", 2: "\x00\xff", 3: `{"n":`})
	reads := countPassRows(t)
	calls = 0
	clearsOne("app.t", bolttable.ClearCodec)(t, path, counting(revised(cl, "app.t", "b")))
	if reads() != 0 || calls != 0 {
		t.Errorf("the clear at open read %d rows and called the index function %d times, want none", reads(), calls)
	}
	putRows(t, path, "app", "app.t", map[uint64]string{1: "not json", 2: "\x00\xff", 3: `{"n":`})
	db, tables := openUnder(t, path, counting(revised(cl, "app.t", "b")))
	before, calls := reads(), 0
	if err := clearIn(t, db, tables["app.t"], ackAll); err != nil {
		t.Fatalf("the Tx.Clear: %v", err)
	}
	if reads() != before || calls != 0 {
		t.Errorf("the Tx.Clear read %d rows and called the index function %d times, want none", reads()-before, calls)
	}
}

func TestClearIsOneTransaction(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	restore := bolttable.SetCommitHook(func(func() error) error { return errors.New("the clear's commit fails") })
	t.Cleanup(restore)
	err = openContract(t, path, revised(cl, "app.t", "b"))
	restore()
	if !errors.Is(err, bolttable.ErrCommit) || errors.Is(err, bolttable.ErrCommitUnknown) {
		t.Fatalf("Open = %v, want ErrCommit", err)
	}
	if after, err := os.ReadFile(path); err != nil || string(after) != string(before) {
		t.Errorf("the data file changed (%v)", err)
	}
	db, _ := openUnder(t, path, cl)
	if entries := pendingOf(t, db); len(entries) != 0 {
		t.Errorf("PendingResets = %+v, want none", entries)
	}
}

func TestPromotionNeedsTwoReleases(t *testing.T) {
	kept := storedPair()
	t.Run("turned on with a codec change", func(t *testing.T) {
		path := createContract(t, kept)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		refusedUnchanged(t, path, revised(kept.kind("app", true), "app.t", "b"), wantContract(diff("app", "app.t",
			storedAsKept(), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])"))))
	})
	t.Run("turned on alone, then a codec change", func(t *testing.T) {
		path := createContract(t, kept)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		opens(nil)(t, path, kept.kind("app", true))
		clearsOne("app.t", bolttable.ClearCodec)(t, path, revised(kept.kind("app", true), "app.t", "b"))
	})
}

func TestPromotionSkippedRelease(t *testing.T) {
	n := storedPair()
	n1, n2 := n.kind("app", true), revised(n.kind("app", true), "app.t", "b")
	t.Run("N to N+2", func(t *testing.T) {
		path := createContract(t, n)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		refusedUnchanged(t, path, n2, func(t *testing.T, err error) {
			t.Helper()
			wantContract(diff("app", "app.t", storedAsKept(), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")))(t, err)
			ce, _ := errors.AsType[*bolttable.ContractError](err)
			var text string
			for _, d := range ce.Differences {
				for _, f := range d.Findings {
					if f.Reason == bolttable.FindingClearBlocked {
						text = f.Declaration
					}
				}
			}
			for _, s := range []string{"open this file once with a release that declares the namespace clearable", "then this release"} {
				if !strings.Contains(text, s) {
					t.Errorf("the clear-blocked finding %q does not hold %q", text, s)
				}
			}
		})
	})
	t.Run("N to N+1 to N+2", func(t *testing.T) {
		path := createContract(t, n)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
		opens(nil)(t, path, n1)
		clearsOne("app.t", bolttable.ClearCodec)(t, path, n2)
	})
}

func TestSealRefusesClearFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	for name, build := range map[string]func(t *testing.T) *bolttable.Schema{
		"a ClearGroup on a kept table": func(t *testing.T) *bolttable.Schema {
			return grouped(storedPair(), "app.t", "app.g").schema(t)
		},
		"a group with an invalid name": func(t *testing.T) *bolttable.Schema {
			return grouped(clearable(), "app.t", "App G").schema(t)
		},
		"a cascade from a clearable table into a kept one": func(t *testing.T) *bolttable.Schema {
			c := contract{
				namespaces: []cns{{id: "app", clearable: true}, {id: "app.k"}},
				tables:     []ctable{{ns: "app", id: "app.t", prefix: 1, rev: "a"}, {ns: "app.k", id: "app.p", prefix: 2, rev: "a"}},
			}
			return c.declaring(cascadeOwns("app.t", "app.p", "c1")).schema(t)
		},
	} {
		t.Run(name, func(t *testing.T) {
			opened, err := bolttable.Open(t.Context(), path, build(t), bolttable.Options{Name: "app"})
			closeIfOpen(t, opened)
			if !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("Open = %v, want ErrMisuse", err)
			}
			if _, serr := os.Lstat(path); !errors.Is(serr, os.ErrNotExist) {
				t.Errorf("the refused Open left %s (%v)", path, serr)
			}
		})
	}
}

func TestConstraintAddedToClearableTable(t *testing.T) {
	cl := clearable()
	rows := map[uint64]string{1: `{"n":1}`, 2: `{"n":2}`}
	t.Run("a unique index", func(t *testing.T) {
		path := createContract(t, cl)
		putRows(t, path, "app", "app.t", rows)
		build := cl.declaring(uniqueByN("u1"))
		clearsOne("app.t", bolttable.ClearConstraint)(t, path, build)
		wantManifestOf(t, path, build, "app", map[string]uint64{"app.t": 2})
	})
	for name, parentNS := range map[string]cns{"a cascade from a clearable parent": {id: "app.p", clearable: true}, "a cascade from a kept parent": {id: "app.p"}} {
		t.Run(name, func(t *testing.T) {
			stored := contract{
				namespaces: []cns{{id: "app", clearable: true}, parentNS},
				tables:     []ctable{{ns: "app.p", id: "app.p.v", prefix: 1, rev: "a"}, {ns: "app", id: "app.t", prefix: 2, rev: "a"}},
			}
			path := createContract(t, stored)
			putRows(t, path, "app.p", "app.p.v", rows)
			putRows(t, path, "app", "app.t", rows)
			before := rowsBytes(t, path, "app.p", "app.p.v")
			build := stored.declaring(cascadeOwns("app.p.v", "app.t", "c1"))
			clearsOne("app.t", bolttable.ClearConstraint)(t, path, build)
			if after := rowsBytes(t, path, "app.p", "app.p.v"); !slices.Equal(before, after) {
				t.Errorf("the parent's rows changed: %q, were %q", after, before)
			}
			wantManifestOf(t, path, build, "app.p", nil)
			wantManifestOf(t, path, build, "app", map[string]uint64{"app.t": 2})
		})
	}
	t.Run("a fresh file and a created table", func(t *testing.T) {
		build := cl.declaring(uniqueByN("u1"))
		path := createContract(t, build)
		if entries, _ := openPending(t, path, build); len(entries) != 0 {
			t.Errorf("a fresh file holds entries %+v", entries)
		}
		created := clearable()
		created.tables = []ctable{{ns: "app", id: "app.u", prefix: 2, rev: "a"}}
		path = createContract(t, created)
		withT := clearable().declaring(uniqueByN("u1"))
		if entries, _ := openPending(t, path, withT); len(entries) != 0 {
			t.Errorf("creating app.t with its index wrote entries %+v", entries)
		}
		wantManifestOf(t, path, withT, "app", map[string]uint64{"app.t": 2})
	})
}

// pendingIndex's stray bucket at by_m's name holds a valid entry, which the
// read gate must still refuse while by_m is pending.
func pendingIndex(t *testing.T, stray bool, pending func(t *testing.T, err error, what string)) {
	t.Helper()
	base := storedPair()
	path := createContract(t, base)
	putRows(t, path, "app", "app.u", map[uint64]string{1: `{"n":1}`})
	if stray {
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			b, err := tx.Bucket([]byte("app")).Bucket([]byte("app.u")).CreateBucket([]byte("i:by_m"))
			if err != nil {
				return err
			}
			return b.Put([]byte("1\x00\x01\x00\x00\x00\x00\x00\x00\x00\x01"), nil)
		})
	}
	var ix *bolttable.Index[uint64, row]
	var owns *bolttable.Cascade
	build := base.declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		var err error
		if ix, err = bolttable.DefineIndex(tables["app.u"], "by_m", bolttable.IndexOptions{Revision: "i1"}, rowEntries); err != nil {
			t.Fatal(err)
		}
		prefix := func(k uint64) []byte { return []byte(strconv.FormatUint(k, 10)) }
		if owns, err = bolttable.DefineCascadeIndex(tables["app.t"], ix, "owns", prefix, bolttable.CascadeOptions[uint64, uint64, row]{Revision: "c1"}); err != nil {
			t.Fatal(err)
		}
	})
	readOnly(t, path, build, func(r *bolttable.ReadTx, tables map[string]*bolttable.Table[uint64, row]) {
		if _, found, err := tables["app.u"].Get(r, 1); err != nil || !found {
			t.Errorf("Get of the table the index is built over = %v, %v, want its row", found, err)
		}
		pending(t, ix.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { return true, nil }), "Index.Scan")
		_, err := seam.CascadeChildren(r, owns, binary.BigEndian.AppendUint64(nil, 1))
		pending(t, err, "a cascade walk through it")
	})
}
