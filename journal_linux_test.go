package bolttable_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

func init() {
	txDoneCases = append(txDoneCases,
		txDoneCase{name: "ReadTx.PendingResets", call: func(_ *fixture, _ *bolttable.Tx, r *bolttable.ReadTx) error {
			_, err := r.PendingResets()
			return err
		}},
		txDoneCase{name: "Tx.Read().PendingResets", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			_, err := tx.Read().PendingResets()
			return err
		}},
		txDoneCase{name: "Tx.AckClear", call: func(_ *fixture, tx *bolttable.Tx, _ *bolttable.ReadTx) error {
			return tx.AckClear("app", "app.users", bolttable.Generation{})
		}},
	)
	storedBytesCases = append(storedBytesCases, storedBytesCase{"the reset journal", func(t *testing.T, marker string, logger *slog.Logger) error {
		cl := clearable()
		path := createContract(t, valued(cl, jsonValue[labelsRow]()))
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"labels":{"` + marker + `":1},"` + marker + `":"` + marker + `"}`})
		db, err := bolttable.Open(t.Context(), path, valued(cl, jsonValue[labelsPlus]()).schema(t), bolttable.Options{Name: "app", Logger: logger})
		closeAtEnd(t, wantStore(t, db, err))
		entries := pendingOf(t, db)
		closeDB(t, db)
		return fmt.Errorf("entries %+v, stored %q", entries, journalBytes(t, path))
	}}, storedBytesCase{"a reset-journal entry that does not split", func(t *testing.T, marker string, logger *slog.Logger) error {
		cl := clearable()
		path := createContract(t, cl)
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
			if err != nil {
				return err
			}
			return j.Put([]byte(marker), []byte(marker))
		})
		db, err := bolttable.Open(t.Context(), path, cl.schema(t), bolttable.Options{Name: "app", Logger: logger})
		closeAtEnd(t, wantStore(t, db, err))
		err = db.View(t.Context(), func(r *bolttable.ReadTx) error {
			_, err := r.PendingResets()
			return err
		})
		if corruptRecord(err, bolttable.LibraryJournal) == nil {
			t.Fatalf("PendingResets = %v, want the journal entry's CorruptRecord", err)
		}
		return err
	}})
}

// genOf is the Generation of table half half in the open whose epoch is
// epoch.
func genOf(epoch [16]byte, half uint64) bolttable.Generation {
	var g bolttable.Generation
	copy(g[:16], epoch[:])
	binary.BigEndian.PutUint64(g[16:], half)
	return g
}

// journalBytes lists every key and value the reset journal stores.
func journalBytes(t *testing.T, path string) []string {
	t.Helper()
	var out []string
	readEngine(t, path, func(tx *bbolt.Tx) error {
		j := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("journal"))
		if j == nil {
			return nil
		}
		return j.ForEach(func(k, v []byte) error {
			out = append(out, string(k)+"="+string(v))
			return nil
		})
	})
	return out
}

// ack runs AckClear of each entry in one Update of db and answers the
// Update's error.
func ack(t *testing.T, db *bolttable.DB, entries ...bolttable.JournalEntry) error {
	t.Helper()
	return db.Update(t.Context(), func(tx *bolttable.Tx) error {
		for _, e := range entries {
			if err := tx.AckClear(e.Namespace, e.Table, e.Generation); err != nil {
				return err
			}
		}
		return nil
	})
}

// clearedTwice is a clearable file whose app.t was cleared twice by two
// value codec changes, its entries pending, and the contract of the last.
func clearedTwice(t *testing.T) (string, contract) {
	t.Helper()
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	openPending(t, path, revised(cl, "app.t", "b"))
	last := revised(cl, "app.t", "c")
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	openPending(t, path, last)
	return path, last
}

func TestJournalEntryPerClearedTable(t *testing.T) {
	stored := grouped(grouped(clearable(), "app.t", "app.g"), "app.u", "app.g")
	stored.tables = append(stored.tables, ctable{ns: "app", id: "app.c", prefix: 3, rev: "a"})
	stored = stored.declaring(cascadeOwns("app.t", "app.c", "c1"))
	newPath := func(t *testing.T) string {
		t.Helper()
		path := createContract(t, stored)
		for _, id := range []string{"app.t", "app.u", "app.c"} {
			putRows(t, path, "app", id, map[uint64]string{1: `{"n":1}`})
		}
		return path
	}
	t.Run("an open's clear", func(t *testing.T) {
		path := newPath(t)
		start := time.Now()
		entries, epoch := openPending(t, path, revised(stored, "app.t", "b"))
		end := time.Now()
		wantClosureEntries(t, entries, epoch, bolttable.ClearCodec)
		for i, e := range entries {
			if !e.At.Equal(entries[0].At) {
				t.Errorf("entry %d's At = %v, want the one reading %v", i, e.At, entries[0].At)
			}
			if e.At.Before(start) || e.At.After(end) {
				t.Errorf("%s's At = %v, want between the open's start %v and its return %v", e.Table, e.At, start, end)
			}
		}
	})
	t.Run("Tx.Clear", func(t *testing.T) {
		path := newPath(t)
		db, tables := openUnder(t, path, stored)
		now := time.Now().Add(-time.Hour).Truncate(time.Second)
		var entries []bolttable.JournalEntry
		if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
			if err := bind(tx, now); err != nil {
				return err
			}
			if err := tx.Clear(tables["app.t"]); err != nil {
				return err
			}
			var err error
			if entries, err = tx.Read().PendingResets(); err != nil {
				return err
			}
			return ackAll(tx)
		}); err != nil {
			t.Fatalf("the clearing Update: %v", err)
		}
		wantClosureEntries(t, entries, db.Epoch(), bolttable.ClearRequested)
		for _, e := range entries {
			if !e.At.Equal(now) {
				t.Errorf("%s's At = %v, want the bound Op's Now %v", e.Table, e.At, now)
			}
		}
	})
}

// wantClosureEntries requires entries to be TestJournalEntryPerClearedTable's
// closure, app.t cleared for reason, app.c and app.u through it, each at
// epoch's table generation 2, sorted by table ID.
func wantClosureEntries(t *testing.T, entries []bolttable.JournalEntry, epoch [16]byte, reason bolttable.ClearReason) {
	t.Helper()
	if len(entries) != 3 {
		t.Fatalf("PendingResets = %+v, want three entries", entries)
	}
	want := map[string][2]string{
		"app.c": {string(bolttable.ClearCascade), "app.t"},
		"app.t": {string(reason), ""},
		"app.u": {string(bolttable.ClearGrouped), "app.t"},
	}
	for _, e := range entries {
		w := want[e.Table]
		if string(e.Reason) != w[0] || e.Cause != w[1] || e.Namespace != "app" {
			t.Errorf("%s's entry = %+v, want reason %s and cause %q", e.Table, e, w[0], w[1])
		}
		if e.Generation != genOf(epoch, 2) {
			t.Errorf("%s's Generation = %x, want the open's epoch and table generation 2", e.Table, e.Generation)
		}
	}
	if !slices.IsSortedFunc(entries, func(a, b bolttable.JournalEntry) int { return strings.Compare(a.Table, b.Table) }) {
		t.Errorf("PendingResets is not sorted by table ID: %+v", entries)
	}
}

func TestJournalSurvivesCrash(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	build := revised(cl, "app.t", "b")
	earlier, earlierEpoch := openPending(t, path, build)
	if len(earlier) != 1 {
		t.Fatalf("the clearing open left %+v, want one entry", earlier)
	}
	l := newLive(t, path, build.schema(t), bolttable.Options{Name: "app"})
	var stale, own error
	var listed []bolttable.JournalEntry
	var hookEpoch [16]byte
	mustOnOpen(t, l, func(ctx context.Context, db *bolttable.DB, r bolttable.Report) error {
		listed, hookEpoch = r.PendingResets, r.Epoch
		stale = db.Update(ctx, func(tx *bolttable.Tx) error { return tx.AckClear("app", "app.t", earlier[0].Generation) })
		if len(listed) == 1 {
			own = db.Update(ctx, func(tx *bolttable.Tx) error { return tx.AckClear("app", "app.t", listed[0].Generation) })
		}
		return nil
	})
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Generation != genOf(hookEpoch, tableHalf(earlier[0].Generation)) || hookEpoch == earlierEpoch {
		t.Errorf("the reopened file lists %+v under epoch %x, want the entry with its own epoch and the stored table half", listed, hookEpoch)
	}
	if !errors.Is(stale, bolttable.ErrMisuse) {
		t.Errorf("AckClear with the earlier open's Generation = %v, want ErrMisuse", stale)
	}
	if own != nil {
		t.Errorf("AckClear with this open's Generation = %v", own)
	}
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if entries, _ := openPending(t, path, build); len(entries) != 0 {
		t.Errorf("after the acknowledgement PendingResets = %+v, want none", entries)
	}
}

// The hook report is read after the commit point, so the upgrade stays
// committed when it fails.
func TestDamagedJournalLeavesTheUpgradeCommitted(t *testing.T) {
	cl := clearable()
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
		if err != nil {
			return err
		}
		return j.Put([]byte("no split"), []byte{0xff})
	})
	damagedFP := fileFingerprint(t, path, []byte("no split"))
	putRows(t, path, "app", "app.u", map[uint64]string{1: `{"n":1}`})
	var byN *bolttable.Index[uint64, row]
	build := revised(cl, "app.t", "b").declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
		var err error
		if byN, err = bolttable.DefineIndex(tables["app.u"], "by_n", bolttable.IndexOptions{Revision: "r1"}, rowEntries); err != nil {
			t.Fatal(err)
		}
	})
	l := newLive(t, path, build.schema(t), bolttable.Options{Name: "app"})
	ran := false
	mustOnOpen(t, l, func(context.Context, *bolttable.DB, bolttable.Report) error {
		ran = true
		return nil
	})
	err := l.Open(t.Context())
	wantJournalFault(t, err, damagedFP)
	if ran {
		t.Error("the Live's open ran its hook over a damaged journal")
	}
	if err == nil || !strings.Contains(err.Error(), "(bolttable.journal, key "+damagedFP+")") {
		t.Errorf("the Live's open = %v, want its text to name the journal entry", err)
	}
	if err := l.Close(closeContext(t)); err != nil {
		t.Fatal(err)
	}
	if left := libraryKeys(t, path, "attempt", "staging"); left["attempt"] || left["staging"] {
		t.Errorf("the failed Live left %v, want its upgrade finished", left)
	}
	db, tables := openUnder(t, path, build)
	if r := db.UpgradeReport(); r.Attempt != 0 || r.Cleared != nil || r.Created != nil {
		t.Errorf("the next open's report = %+v, want no upgrade", r)
	}
	view(t, db, func(r *bolttable.ReadTx) {
		if _, found, err := tables["app.t"].Get(r, 1); found || err != nil {
			t.Errorf("app.t's row 1: found %v, %v; want the clear committed", found, err)
		}
		_, err := r.PendingResets()
		wantJournalFault(t, err, damagedFP)
	})
	view(t, db, func(r *bolttable.ReadTx) {
		var hits []bolttable.IndexHit[uint64]
		err := byN.Scan(r, bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) {
			hits = append(hits, h)
			return true, nil
		})
		if err != nil || len(hits) != 1 || string(hits[0].IndexKey) != "1" || hits[0].RowKey != 1 {
			t.Errorf("by_n holds %+v (%v), want the staged entry 1 of row 1", hits, err)
		}
	})
	closeDB(t, db)
}

func TestAckClearExact(t *testing.T) {
	path, last := clearedTwice(t)
	db, tables := openUnder(t, path, last)
	entries := pendingOf(t, db)
	if len(entries) != 2 || tableHalf(entries[0].Generation) != 2 || tableHalf(entries[1].Generation) != 3 {
		t.Fatalf("PendingResets = %+v, want app.t's entries at table generations 2 and 3", entries)
	}
	if err := ack(t, db, entries[1]); err != nil {
		t.Fatalf("AckClear: %v", err)
	}
	if left := pendingOf(t, db); len(left) != 1 || left[0].Generation != entries[0].Generation {
		t.Errorf("after one AckClear PendingResets = %+v, want only %+v", left, entries[0])
	}
	if err := ack(t, db, entries[1]); err != nil {
		t.Errorf("AckClear of an absent entry = %v, want nil", err)
	}
	for name, call := range map[string]func(tx *bolttable.Tx) error{
		"an unknown table ID": func(tx *bolttable.Tx) error { return tx.AckClear("app", "app.zz", entries[0].Generation) },
		"the zero Generation": func(tx *bolttable.Tx) error { return tx.AckClear("app", "app.t", bolttable.Generation{}) },
		"another namespace":   func(tx *bolttable.Tx) error { return tx.AckClear("other", "app.t", entries[0].Generation) },
	} {
		t.Run(name, func(t *testing.T) {
			if err := db.Update(t.Context(), func(tx *bolttable.Tx) error {
				if err := call(tx); !errors.Is(err, bolttable.ErrMisuse) {
					t.Errorf("AckClear = %v, want ErrMisuse", err)
				}
				return tables["app.u"].Put(tx, 1, &row{N: 1})
			}); err != nil {
				t.Errorf("a Put after the refusal = %v, want it to commit", err)
			}
			if left := pendingOf(t, db); len(left) != 1 {
				t.Errorf("PendingResets = %+v, want the one entry left", left)
			}
		})
	}
}

func TestPendingEntryNeverLost(t *testing.T) {
	cl := grouped(grouped(clearable(), "app.t", "app.g"), "app.u", "app.g")
	path := createContract(t, cl)
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1}`})
	openPending(t, path, revised(cl, "app.t", "b"))
	withoutU := contract{namespaces: cl.namespaces, tables: []ctable{revised(cl, "app.t", "b").tables[0]}}
	withoutU.tables[0].o.ClearGroup = ""
	db, _ := openUnder(t, path, withoutU)
	var u bolttable.JournalEntry
	for _, e := range pendingOf(t, db) {
		if e.Table == "app.u" {
			u = e
		}
	}
	if u.Table == "" {
		t.Fatal("no entry of app.u is pending")
	}
	if err := ack(t, db, u); !errors.Is(err, bolttable.ErrMisuse) {
		t.Errorf("AckClear of a stored table the build does not declare = %v, want ErrMisuse", err)
	}
	if left := pendingOf(t, db); !slices.ContainsFunc(left, func(e bolttable.JournalEntry) bool { return e.Table == "app.u" }) {
		t.Errorf("app.u's entry is gone: %+v", left)
	}
	t.Run("Tx.Clear", func(t *testing.T) {
		db, tables, _ := newTxClearStore(t, bolttable.Options{})
		reconcile := func(tx *bolttable.Tx) error { return tables["app.k1"].Put(tx, 1, &row{N: 0}) }
		if err := clearIn(t, db, tables["app.t"], reconcile); !errors.Is(err, bolttable.ErrClearUnacknowledged) {
			t.Fatalf("an Update that clears and acknowledges nothing = %v, want ErrClearUnacknowledged", err)
		}
		wantUncleared(t, db, tables)
		if n, _ := rowN(t, db, tables["app.k1"], 1); n != 1 {
			t.Errorf("the kept row naming app.t's row 1 has n %d after the refused Update, want 1", n)
		}
		if err := clearIn(t, db, tables["app.t"], func(tx *bolttable.Tx) error {
			if err := reconcile(tx); err != nil {
				return err
			}
			return ackAll(tx)
		}); err != nil {
			t.Fatalf("an Update that clears, reconciles and acknowledges = %v", err)
		}
		if _, ok := rowN(t, db, tables["app.t"], 1); ok {
			t.Error("app.t kept its row 1 after the acknowledged clear")
		}
		if n, _ := rowN(t, db, tables["app.k1"], 1); n != 0 {
			t.Errorf("the reconciled kept row has n %d, want 0", n)
		}
		if p := pendingOf(t, db); len(p) != 0 {
			t.Errorf("PendingResets = %+v, want none", p)
		}
	})
}

func TestPendingResetsReported(t *testing.T) {
	path, last := clearedTwice(t)
	rec, logger := newRecorder()
	l := newLive(t, path, last.schema(t), bolttable.Options{Name: "app", Logger: logger})
	var hooked []bolttable.JournalEntry
	mustOnOpen(t, l, func(_ context.Context, _ *bolttable.DB, r bolttable.Report) error {
		hooked = r.PendingResets
		return nil
	})
	if err := l.Open(t.Context()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := l.Reopen(closeContext(t)); err != nil {
			t.Fatal(err)
		}
	}
	r, err := l.Report(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(hooked) != 2 || len(r.PendingResets) != 2 {
		t.Errorf("the hook's Report lists %+v and Live.Report %+v, want app.t's two entries", hooked, r.PendingResets)
	}
	lines := 0
	for _, rec := range rec.all() {
		if rec.Message != "bolttable.reset.pending" {
			continue
		}
		lines++
		a := attrs(rec)
		if a["table_id"].String() != "app.t" || a["code"].String() != string(bolttable.ClearCodec) {
			t.Errorf("a reset.pending line carries %v", a)
		}
	}
	if lines != 6 {
		t.Errorf("three opens logged %d reset.pending lines, want one per entry per open, 6", lines)
	}
}

// putJournalEntry writes a pending entry of table id of namespace ns at
// table generation 1, its reason reason and its At the epoch.
func putJournalEntry(t *testing.T, path, ns, id, reason string) {
	t.Helper()
	str := func(b []byte, s string) []byte { return append(binary.AppendUvarint(b, uint64(len(s))), s...) }
	v := binary.BigEndian.AppendUint64(binary.AppendUvarint(str(str(nil, reason), ""), 0), 0)
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
		if err != nil {
			return err
		}
		return j.Put(binary.BigEndian.AppendUint64([]byte(ns+"\x00"+id+"\x00"), 1), v)
	})
}

// The reset.pending line names a table and reason only as the build and
// this package declare them.
func TestPendingLogNamesOnlyDeclared(t *testing.T) {
	path := createContract(t, clearable())
	putJournalEntry(t, path, "app", "app.t", "later")
	putJournalEntry(t, path, "app", "app.z", string(bolttable.ClearCodec))
	putJournalEntry(t, path, "app.other", "app.t", string(bolttable.ClearCodec))
	rec, logger := newRecorder()
	db, err := bolttable.Open(t.Context(), path, clearable().schema(t), bolttable.Options{Name: "app", Logger: logger})
	closeDB(t, wantStore(t, db, err))
	var got [][2]string
	for _, r := range rec.all() {
		if r.Message == "bolttable.reset.pending" {
			a := attrs(r)
			got = append(got, [2]string{a["table_id"].String(), a["code"].String()})
		}
	}
	want := [][2]string{{"app.t", "[*]"}, {"[*]", string(bolttable.ClearCodec)}, {"[*]", string(bolttable.ClearCodec)}}
	if !slices.Equal(got, want) {
		t.Errorf("reset.pending lines = %v, want %v", got, want)
	}
}

func TestJournalKeepsFindings(t *testing.T) {
	cl := clearable()
	path := createContract(t, valued(cl, jsonValue[moreMembers]()))
	const secret = "row-value-Zq4"
	putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1,"extra":"` + secret + `"}`})
	key := fileFingerprint(t, path, rowKey(1))
	openPending(t, path, cl)
	entries, _ := openPending(t, path, cl)
	if len(entries) != 1 || len(entries[0].Findings) != 1 {
		t.Fatalf("after a restart PendingResets = %+v, want one entry with one finding", entries)
	}
	f := entries[0].Findings[0]
	want := notKept(fileFingerprint(t, path, []byte("extra")), key)
	if f.Reason != want.Reason || f.Declaration != want.Declaration || !slices.Equal(f.Keys, want.Keys) {
		t.Errorf("the finding = %+v, want %+v", f, want)
	}
	for _, kv := range journalBytes(t, path) {
		if strings.Contains(kv, secret) {
			t.Errorf("the journal stores the row's bytes: %q", kv)
		}
	}
}

// journalValue encodes a journal entry's value in the layout an earlier
// tag wrote: the reason, the cause, the finding count and each finding's
// reason, printed declaration, key count and keys, then At's Unix
// nanoseconds.
func journalValue(reason, cause string, keys []string, at time.Time) []byte {
	str := func(b []byte, s string) []byte { return append(binary.AppendUvarint(b, uint64(len(s))), s...) }
	b := str(str(nil, reason), cause)
	b = binary.AppendUvarint(b, 1)
	b = str(str(b, "descriptor"), `member "x" (not kept)`)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		b = str(b, k)
	}
	return binary.BigEndian.AppendUint64(b, uint64(at.UnixNano()))
}

func TestPendingResetsRefusesDamagedEntries(t *testing.T) {
	cl := clearable()
	good := append([]byte("app\x00app.t\x00"), binary.BigEndian.AppendUint64(nil, 1)...)
	nine := make([]string, 9)
	for i := range nine {
		nine[i] = fmt.Sprintf("%016x", i)
	}
	for name, kv := range map[string][2][]byte{
		"a key that does not split":   {[]byte("app.t"), journalValue("descriptor", "", nil, time.Unix(1, 0))},
		"a value that does not split": {good, journalValue("descriptor", "", nil, time.Unix(1, 0))[:3]},
		"more than 8 keys":            {good, journalValue("descriptor", "", nine, time.Unix(1, 0))},
	} {
		t.Run(name, func(t *testing.T) {
			path := createContract(t, cl)
			db, _ := openUnder(t, path, cl)
			closeDB(t, db)
			writeEngine(t, path, func(tx *bbolt.Tx) error {
				j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
				if err != nil {
					return err
				}
				return j.Put(kv[0], kv[1])
			})
			fp := fileFingerprint(t, path, kv[0])
			db, _ = openUnder(t, path, cl)
			err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
				_, err := r.PendingResets()
				return err
			})
			wantJournalFault(t, err, fp)
		})
	}
	t.Run("an entry an earlier tag wrote reads [*]", func(t *testing.T) {
		path := createContract(t, cl)
		at := time.Unix(1700000000, 5)
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			j, err := tx.Bucket(bolttable.LibraryBucket).CreateBucketIfNotExists([]byte("journal"))
			if err != nil {
				return err
			}
			return j.Put(good, journalValue("descriptor", "", []string{"0123456789abcdef"}, at))
		})
		db, _ := openUnder(t, path, cl)
		entries := pendingOf(t, db)
		if len(entries) != 1 || entries[0].Namespace != "app" || entries[0].Table != "app.t" || entries[0].Reason != bolttable.ClearDescriptor ||
			entries[0].Cause != "" || !entries[0].At.Equal(at) || tableHalf(entries[0].Generation) != 1 || len(entries[0].Findings) != 1 {
			t.Fatalf("PendingResets = %+v, want the planted entry", entries)
		}
		if f := entries[0].Findings[0]; f.Reason != bolttable.FindingDescriptor || f.Declaration != "[*]" || !slices.Equal(f.Keys, []string{"0123456789abcdef"}) {
			t.Errorf("the planted finding reads %+v, want its reason and keys with the declaration [*]", f)
		}
		if err := ack(t, db, entries[0]); err != nil {
			t.Fatalf("AckClear of the planted entry: %v", err)
		}
		if left := pendingOf(t, db); len(left) != 0 {
			t.Errorf("after its AckClear PendingResets = %+v, want none", left)
		}
	})
}
