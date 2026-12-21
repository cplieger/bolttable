package bolttable_test

import (
	"bytes"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// The stored-name arms of TestErrorsCarryNoStoredBytes: each plants a
// stored name holding the marker where a declaration's name goes.
func init() {
	for _, a := range storedNameArms {
		storedBytesCases = append(storedBytesCases, storedBytesCase{"the stored name in " + a.name, a.run})
	}
}

// plantedLen is the length of each planted name and of the placeholder
// a stored build declares in its place, so a length-delimited record
// keeps its shape.
const plantedLen = 24

// planted is the i-th name an arm plants for marker m after prefix, and
// the placeholder ID the stored build declares where it goes. The two
// sort alike among the names the arms declare, so the stored order holds.
func planted(m, prefix string, i int) (name, holder string) {
	tag := strconv.Itoa(i)
	name, holder = prefix+"/\n"+m+tag, prefix+"aplant"+tag
	if m == tokenMarker {
		name, holder = prefix+m+tag, prefix+"tok_plant"+tag
	}
	return name + strings.Repeat("z", plantedLen-len(name)), holder + strings.Repeat("z", plantedLen-len(holder))
}

// plantNames rewrites path with every placeholder of pairs ({placeholder,
// name}) replaced by its name in each bucket name, key and value.
func plantNames(t *testing.T, path string, pairs ...[2]string) {
	t.Helper()
	swap := func(b []byte) []byte {
		for _, p := range pairs {
			b = bytes.ReplaceAll(b, []byte(p[0]), []byte(p[1]))
		}
		return b
	}
	writeEngine(t, path, func(tx *bbolt.Tx) error {
		var names [][]byte
		if err := tx.ForEach(func(name []byte, _ *bbolt.Bucket) error {
			names = append(names, slices.Clone(name))
			return nil
		}); err != nil {
			return err
		}
		for _, name := range names {
			tr := copyTree(tx.Bucket(name))
			if err := tx.DeleteBucket(name); err != nil {
				return err
			}
			b, err := tx.CreateBucket(swap(name))
			if err != nil {
				return err
			}
			if err := tr.put(b, swap); err != nil {
				return err
			}
		}
		return nil
	})
}

// bucketTree is a bucket's contents, copied out of its transaction.
type bucketTree struct {
	kids map[string]bucketTree
	kvs  [][2][]byte
	seq  uint64
}

func copyTree(b *bbolt.Bucket) bucketTree {
	tr := bucketTree{seq: b.Sequence(), kids: map[string]bucketTree{}}
	_ = b.ForEach(func(k, v []byte) error {
		if v == nil {
			tr.kids[string(k)] = copyTree(b.Bucket(k))
		} else {
			tr.kvs = append(tr.kvs, [2][]byte{slices.Clone(k), slices.Clone(v)})
		}
		return nil
	})
	return tr
}

func (tr bucketTree) put(b *bbolt.Bucket, swap func([]byte) []byte) error {
	if err := b.SetSequence(tr.seq); err != nil {
		return err
	}
	for _, kv := range tr.kvs {
		if err := b.Put(swap(kv[0]), swap(kv[1])); err != nil {
			return err
		}
	}
	for _, k := range slices.Sorted(maps.Keys(tr.kids)) {
		c, err := b.CreateBucket(swap([]byte(k)))
		if err != nil {
			return err
		}
		if err := tr.kids[k].put(c, swap); err != nil {
			return err
		}
	}
	return nil
}

// openBoth opens path under c writable and read-only, logging through
// logger, reads row 1 of each table of c in the read-only open, and
// answers the writable open's answer and every answer joined.
func openBoth(t *testing.T, path string, c contract, logger *slog.Logger) (writable, all error) {
	t.Helper()
	return openEach(t, path, c, openLoggers{writable: logger, readOnly: logger})
}

type openLoggers struct{ writable, readOnly *slog.Logger }

func openEach(t *testing.T, path string, c contract, logs openLoggers) (writable, all error) {
	t.Helper()
	s, tables := c.declare(t)
	db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", Logger: logs.writable})
	err = closeAnswer(t, db, err)
	var reads error
	r, rerr := bolttable.OpenReadOnly(t.Context(), path, s, bolttable.ReadOptions{Logger: logs.readOnly})
	if r != nil {
		reads = r.View(t.Context(), func(rt *bolttable.ReadTx) error {
			var errs []error
			for _, id := range slices.Sorted(maps.Keys(tables)) {
				if tb, ok := tables[id].(*bolttable.Table[uint64, row]); ok {
					_, _, gerr := tb.Get(rt, 1)
					errs = append(errs, gerr)
				}
			}
			return errors.Join(errs...)
		})
	}
	rerr = closeAnswer(t, r, rerr)
	t.Logf("Open = %v; OpenReadOnly = %v; reads = %v", err, rerr, reads)
	return err, errors.Join(err, rerr, reads)
}

// wantCorruptAt requires err to be a CorruptManifest naming ns and table.
func wantCorruptAt(t *testing.T, err error, ns, table string) {
	t.Helper()
	ce, ok := errors.AsType[*bolttable.CorruptError](err)
	if !ok || ce.What != bolttable.CorruptManifest || ce.Namespace != ns || ce.Table != table {
		t.Errorf("err = %v, want a CorruptManifest naming %q and %q", err, ns, table)
	}
}

// wantRefused requires err to be a contract refusal: a *ContractError or
// an ErrUpgradeBlocked.
func wantRefused(t *testing.T, err error) {
	t.Helper()
	if _, ok := errors.AsType[*bolttable.ContractError](err); !ok && !errors.Is(err, bolttable.ErrUpgradeBlocked) {
		t.Errorf("err = %v, want a contract refusal", err)
	}
}

// teeRecorder answers a recorder and a logger writing to it and to logger.
func teeRecorder(logger *slog.Logger) (*recorder, *slog.Logger) {
	rec, _ := newRecorder()
	return rec, slog.New(slog.NewMultiHandler(logger.Handler(), rec))
}

// wantPendingLines requires rec to hold exactly the
// bolttable.reset.pending lines want ({table_id, code}), in any order.
func wantPendingLines(t *testing.T, rec *recorder, want ...[2]string) {
	t.Helper()
	var got [][2]string
	for _, r := range rec.all() {
		if r.Message == "bolttable.reset.pending" {
			a := attrs(r)
			got = append(got, [2]string{a["table_id"].String(), a["code"].String()})
		}
	}
	byLine := func(a, b [2]string) int { return strings.Compare(a[0]+"\x00"+a[1], b[0]+"\x00"+b[1]) }
	slices.SortFunc(got, byLine)
	want = slices.SortedFunc(slices.Values(want), byLine)
	if !slices.Equal(got, want) {
		t.Errorf("reset.pending lines = %v, want %v", got, want)
	}
}

func opensLogPending(t *testing.T, path string, c contract, logger *slog.Logger, opens int, want ...[2]string) error {
	t.Helper()
	var errs []error
	for range opens {
		wrec, wl := teeRecorder(logger)
		rrec, rl := teeRecorder(logger)
		_, all := openEach(t, path, c, openLoggers{writable: wl, readOnly: rl})
		if all != nil {
			t.Errorf("the opens = %v, want each to succeed", all)
		}
		wantPendingLines(t, wrec, want...)
		wantPendingLines(t, rrec, want...)
		errs = append(errs, all)
	}
	return errors.Join(errs...)
}

// storedNamesFile creates a store under stored with placeholder held
// where the arm plants, then plants name there; it answers the path.
func storedNamesFile(t *testing.T, stored contract, pairs ...[2]string) string {
	t.Helper()
	path := createContract(t, stored)
	plantNames(t, path, pairs...)
	return path
}

// plantedRowTok and plantedRowPath are row with one more member, under
// the placeholder JSON name of the token and the path run.
type (
	plantedRowTok struct {
		P string `json:"tok_plant0zzzzzzzzzzzzzz"`
		N int    `json:"n"`
	}
	plantedRowPath struct {
		P string `json:"aplant0zzzzzzzzzzzzzzzzz"`
		N int    `json:"n"`
	}
)

var storedNameArms = []storedBytesCase{
	{"a namespace bucket no manifest records", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "", 0)
		path := createContract(t, storedPair())
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			_, err := tx.CreateBucket([]byte(name))
			return err
		})
		err, both := openBoth(t, path, storedPair(), logger)
		wantCorruptAt(t, err, "[*]", "")
		return both
	}},
	{"a table bucket the manifest does not record", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "app.", 0)
		path := createContract(t, storedPair())
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			_, err := tx.Bucket([]byte("app")).CreateBucket([]byte(name))
			return err
		})
		err, both := openBoth(t, path, storedPair(), logger)
		wantCorruptAt(t, err, "app", "[*]")
		return both
	}},
	{"a manifest key holding a bucket", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "", 0)
		path := createContract(t, storedPair())
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			_, err := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest")).CreateBucket([]byte(name))
			return err
		})
		err, both := openBoth(t, path, storedPair(), logger)
		wantCorruptAt(t, err, "[*]", "")
		return both
	}},
	{"a manifest that does not decode", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "", 0)
		path := createContract(t, storedPair())
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			return tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest")).Put([]byte(name), []byte("btm2\x01\xff"))
		})
		err, both := openBoth(t, path, storedPair(), logger)
		wantCorruptAt(t, err, "[*]", "")
		return both
	}},
	{"a manifest header this build does not know", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "", 0)
		path := createContract(t, storedPair())
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			mb := tx.Bucket(bolttable.LibraryBucket).Bucket([]byte("manifest"))
			return mb.Put([]byte(name), append([]byte("btm9\x01"), mb.Get([]byte("app"))[5:]...))
		})
		err, both := openBoth(t, path, storedPair(), logger)
		if !errors.Is(err, bolttable.ErrFormat) && !errors.Is(err, bolttable.ErrNewerBuild) {
			t.Errorf("err = %v, want a refusal of the manifest's header", err)
		}
		return both
	}},
	{"the schema record", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "", 0)
		path := createContract(t, storedPair())
		writeEngine(t, path, func(tx *bbolt.Tx) error {
			return tx.Bucket(bolttable.LibraryBucket).Put([]byte("schema"), []byte(name))
		})
		err, both := openBoth(t, path, storedPair(), logger)
		if !errors.Is(err, bolttable.ErrFormat) {
			t.Errorf("err = %v, want ErrFormat", err)
		}
		return both
	}},
	{"a namespace whose bucket is missing", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "", 0)
		stored := storedPair()
		stored.namespaces = append(slices.Clone(stored.namespaces), cns{id: holder})
		stored.tables = append(slices.Clone(stored.tables), ctable{ns: holder, id: holder + ".x", prefix: 3, rev: "a"})
		path := createContract(t, stored)
		writeEngine(t, path, func(tx *bbolt.Tx) error { return tx.DeleteBucket([]byte(holder)) })
		plantNames(t, path, [2]string{holder, name})
		err, both := openBoth(t, path, storedPair(), logger)
		wantCorruptAt(t, err, "[*]", "")
		return both
	}},
	{"a table whose bucket is missing", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "app.", 0)
		stored := storedPair()
		stored.tables = append(slices.Clone(stored.tables), ctable{ns: "app", id: holder, prefix: 3, rev: "a"})
		path := createContract(t, stored)
		writeEngine(t, path, func(tx *bbolt.Tx) error { return tx.Bucket([]byte("app")).DeleteBucket([]byte(holder)) })
		plantNames(t, path, [2]string{holder, name})
		err, both := openBoth(t, path, storedPair(), logger)
		wantCorruptAt(t, err, "app", "[*]")
		return both
	}},
	{"a stored table the build does not declare in a clear closure", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "app.", 0)
		stored := grouped(clearable(), "app.t", "app.g")
		stored.tables = append(slices.Clone(stored.tables), ctable{ns: "app", id: holder, prefix: 3, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}})
		path := storedNamesFile(t, stored, [2]string{holder, name})
		err, both := openBoth(t, path, grouped(revised(clearable(), "app.t", "b"), "app.t", "app.g"), logger)
		wantContractErr(t, err, diff("app", "app.t", blockedBy("[*]", "unknown to this build"), finding(bolttable.FindingCodec, "value codec bolttable.json (revision [*])")))
		return both
	}},
	{"a stored table the build does not declare in a Tx.Clear closure", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "app.", 0)
		stored := grouped(clearable(), "app.t", "app.g")
		stored.tables = append(slices.Clone(stored.tables), ctable{ns: "app", id: holder, prefix: 3, rev: "a", o: bolttable.TableOptions{ClearGroup: "app.g"}})
		path := storedNamesFile(t, stored, [2]string{holder, name})
		s, tables := declareRows(t, grouped(clearable(), "app.t", "app.g"))
		db, err := bolttable.Open(t.Context(), path, s, bolttable.Options{Name: "app", Logger: logger})
		defer closeDB(t, wantStore(t, db, err))
		err = update(t, db, func(tx *bolttable.Tx) error {
			if err := bind(tx, time.Now()); err != nil {
				return err
			}
			return tx.Clear(tables["app.t"])
		})
		ce, ok := errors.AsType[*bolttable.ClearRefusedError](err)
		if want := []bolttable.ClearBlock{{Namespace: "app", Table: "[*]", Why: "unknown"}}; !ok || !slices.Equal(ce.Blocks, want) {
			t.Errorf("Tx.Clear = %v, want a *ClearRefusedError with the blocks %+v", err, want)
		}
		return err
	}},
	{"a stored namespace holding a declared table", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "app.", 0)
		stored := storedPair()
		stored.namespaces = append(slices.Clone(stored.namespaces), cns{id: holder})
		stored.tables = []ctable{{ns: holder, id: "app.t", prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "a"}}
		path := storedNamesFile(t, stored, [2]string{holder, name})
		err, both := openBoth(t, path, storedPair(), logger)
		wantRefused(t, err)
		return both
	}},
	{"a stored table holding a declared prefix", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "app.", 0)
		stored := storedPair()
		stored.tables = []ctable{{ns: "app", id: holder, prefix: 1, rev: "a"}, {ns: "app", id: "app.u", prefix: 2, rev: "a"}}
		path := storedNamesFile(t, stored, [2]string{holder, name})
		err, both := openBoth(t, path, storedPair(), logger)
		wantRefused(t, err)
		return both
	}},
	{"stored indexes and a counter the build drops", func(t *testing.T, m string, logger *slog.Logger) error {
		var pairs [][2]string
		holders := make([]string, 3)
		for i := range holders {
			name, holder := planted(m, "", i)
			pairs, holders[i] = append(pairs, [2]string{holder, name}), holder
		}
		stored := storedPair().declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], holders[0], "a", false)
			declareIndex(t, tables["app.t"], holders[1], "a", false)
			declareCounter(t, tables["app.t"], holders[2], "a")
		})
		path := storedNamesFile(t, stored, pairs...)
		err, both := openBoth(t, path, storedPair(), logger)
		if err != nil {
			t.Errorf("Open = %v, want the stored structures dropped", err)
		}
		wantManifestOf(t, path, storedPair(), "app", nil)
		if buckets, counters := tableBuckets(t, path, "app.t"); !slices.Equal(buckets, []string{"r"}) || counters != nil {
			t.Errorf("app.t holds buckets %v and counter keys %v after the drop, want its rows bucket alone", buckets, counters)
		}
		return both
	}},
	{"a stored unique index the build does not declare", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "", 0)
		stored := storedPair().declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareIndex(t, tables["app.t"], holder, "a", true)
		})
		path := storedNamesFile(t, stored, [2]string{holder, name})
		// The token run declares the planted name as a namespace, another
		// role, which must not name the stored index.
		build := storedPair()
		if m == tokenMarker {
			build.namespaces = append(slices.Clone(build.namespaces), cns{id: name})
			build.tables = append(slices.Clone(build.tables), ctable{ns: name, id: name + ".x", prefix: 3, rev: "a"})
		}
		err, both := openBoth(t, path, build, logger)
		wantRefused(t, err)
		return both
	}},
	{"a stored index revision", func(t *testing.T, m string, logger *slog.Logger) error {
		// A revision is not an ID, and both markers pass its rules.
		_, holder := planted(m, "", 0)
		name := m + strings.Repeat("z", plantedLen-len(m))
		stored := storedPair().declaring(uniqueByN(holder))
		path := storedNamesFile(t, stored, [2]string{holder, name})
		err, both := openBoth(t, path, storedPair().declaring(uniqueByN("a")), logger)
		wantRefused(t, err)
		return both
	}},
	{"a stored cascade the build does not declare", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "", 0)
		stored := storedPair().declaring(func(t *testing.T, tables map[string]*bolttable.Table[uint64, row]) {
			declareCascade(t, tables["app.t"], tables["app.u"], holder, "a")
		})
		path := storedNamesFile(t, stored, [2]string{holder, name})
		err, both := openBoth(t, path, storedPair(), logger)
		wantRefused(t, err)
		return both
	}},
	{"a stored key format", func(t *testing.T, m string, logger *slog.Logger) error {
		const format = "bolttable.uint64"
		name := "/\n" + m
		if m == tokenMarker {
			name = m
		}
		name += strings.Repeat("z", len(format)-len(name))
		path := storedNamesFile(t, storedPair(), [2]string{format, name})
		key := finding(bolttable.FindingCodec, "key codec [*] (revision [*])")
		err, both := openBoth(t, path, storedPair(), logger)
		wantContractErr(t, err, diff("app", "app.t", key), diff("app", "app.u", key))
		// A build that declares the kept namespace clearable is told to
		// pass through a release first.
		err, promoted := openBoth(t, path, storedPair().kind("app", true), logger)
		wantContractErr(t, err, diff("app", "app.t", storedAsKept(), key), diff("app", "app.u", storedAsKept(), key))
		return errors.Join(both, promoted)
	}},
	{"stored feature sections", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "", 0)
		path := createContract(t, storedPair())
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, name, "app.t") })
		rewriteManifest(t, path, "app", func(b []byte) []byte { return bolttable.AddSection("app", b, name+"n", "") })
		err, both := openBoth(t, path, revised(storedPair(), "app.t", "b"), logger)
		wantRefused(t, err)
		return both
	}},
	{"a stored clear group", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "", 0)
		stored := grouped(grouped(clearable(), "app.t", holder), "app.u", holder)
		path := storedNamesFile(t, stored, [2]string{holder, name})
		// The first open clears both tables; every open after it logs
		// the journal's pending entries again.
		return opensLogPending(t, path, revised(clearable(), "app.t", "b"), logger, 2,
			[2]string{"app.t", string(bolttable.ClearCodec)}, [2]string{"app.u", string(bolttable.ClearGrouped)})
	}},
	{"a pending entry of an unknown table and reason", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "app.", 0)
		path := createContract(t, clearable())
		putJournalEntry(t, path, "app", name, name)
		return opensLogPending(t, path, clearable(), logger, 1, [2]string{"[*]", "[*]"})
	}},
	{"a stored JSON member", func(t *testing.T, m string, logger *slog.Logger) error {
		name, holder := planted(m, "", 0)
		value := jsonValue[plantedRowPath]()
		if m == tokenMarker {
			value = jsonValue[plantedRowTok]()
		}
		path := storedNamesFile(t, valued(storedPair(), value), [2]string{holder, name})
		member := strings.ReplaceAll(name, "\n", `\n`)
		putRows(t, path, "app", "app.t", map[uint64]string{1: `{"n":1,"` + member + `":"x"}`})
		err, both := openBoth(t, path, storedPair(), logger)
		wantRefused(t, err)
		return both
	}},
	{"a caller's AckClear and DeleteUnparsableRows", func(t *testing.T, m string, logger *slog.Logger) error {
		name, _ := planted(m, "app.", 0)
		path := createContract(t, clearable())
		db, err := bolttable.Open(t.Context(), path, clearable().schema(t), bolttable.Options{Name: "app", Logger: logger})
		closeAtEnd(t, wantStore(t, db, err))
		var g bolttable.Generation
		epoch := db.Epoch()
		copy(g[:], epoch[:])
		g[len(g)-1] = 1
		ack := update(t, db, func(tx *bolttable.Tx) error { return tx.AckClear("app", name, g) })
		closeDB(t, db)
		l, err := bolttable.TryLockPath(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Release() }()
		_, del := bolttable.DeleteUnparsableRows(t.Context(), path, clearable().schema(t), bolttable.Options{Name: "app", Logger: logger, Lock: l}, name)
		if !errors.Is(ack, bolttable.ErrMisuse) || !strings.Contains(ack.Error(), "a table the build does not declare") {
			t.Errorf("AckClear = %v, want its ErrMisuse for an undeclared table", ack)
		}
		if !errors.Is(del, bolttable.ErrMisuse) || !strings.Contains(del.Error(), "a table the schema does not declare") {
			t.Errorf("DeleteUnparsableRows = %v, want its ErrMisuse for an undeclared table", del)
		}
		return errors.Join(ack, del)
	}},
}
