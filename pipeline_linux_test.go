package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
)

func init() {
	writePaths = append(writePaths,
		writePath{name: "Put of a new row", run: func(t *testing.T, f *fixture) {
			mustPut(t, f, 4, user{Email: "d@x", Name: "d", Tags: []string{"t1"}})
		}},
		writePath{name: "Put changing every entry", run: func(t *testing.T, f *fixture) {
			mustPut(t, f, 1, user{Email: "a2@x", Name: "a2", Tags: []string{"t3"}})
		}},
		writePath{name: "Put changing a projection only", run: func(t *testing.T, f *fixture) {
			mustPut(t, f, 2, user{Email: "b@x", Name: "b2", Tags: []string{"t2"}})
		}},
		writePath{name: "Put of a byte-identical row", run: func(t *testing.T, f *fixture) {
			mustPut(t, f, 2, seedRows[2])
		}},
		writePath{name: "Delete", run: func(t *testing.T, f *fixture) {
			if deleted := mustDelete(t, f, 1); !deleted {
				t.Error("Delete of a stored row answered false")
			}
		}},
		writePath{name: "Delete of an absent row", run: func(t *testing.T, f *fixture) {
			if deleted := mustDelete(t, f, 9); deleted {
				t.Error("Delete of an absent row answered true")
			}
		}},
		writePath{name: "Puts and Deletes in one Batch group", run: func(t *testing.T, f *fixture) {
			t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
			got := joinInOrder(t, f.db, nil,
				func(tx *bolttable.Tx) error { return f.users.Put(tx, 5, &user{Email: "e@x", Tags: []string{"t2"}}) },
				func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 2); return err },
				func(tx *bolttable.Tx) error { return f.users.Put(tx, 3, &user{Email: "b@x"}) })
			allCommit(t, got)
		}},
	)
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{name: "Put over an undecodable marked row", run: putOverMarkedRow},
		storedBytesCase{name: "Put whose index refuses a marked value", run: func(t *testing.T, marker string, logger *slog.Logger) error {
			return indexFailsOnMarkedValue(t, marker, logger, func(v *user) error { return fmt.Errorf("refused setting %q", v.Name) })
		}},
		storedBytesCase{name: "Put whose index panics with a marked value", run: func(t *testing.T, marker string, logger *slog.Logger) error {
			return indexFailsOnMarkedValue(t, marker, logger, func(v *user) error { panic("row " + v.Name) })
		}},
		storedBytesCase{name: "Put conflicting on a marked index key", run: conflictOnMarkedKey},
		storedBytesCase{name: "Put over a dangling entry under a marked key", run: danglingMarkedEntry},
	)
}

const pkgPath = "github.com/cplieger/bolttable/v2_test"

func update(t *testing.T, db *bolttable.DB, fn func(tx *bolttable.Tx) error) error {
	t.Helper()
	return db.Update(t.Context(), fn)
}

func mustPut(t *testing.T, f *fixture, k uint64, v user) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, k, &v) }); err != nil {
		t.Fatalf("Put %d: %v", k, err)
	}
}

func mustDelete(t *testing.T, f *fixture, k uint64) bool {
	t.Helper()
	var deleted bool
	if err := update(t, f.db, func(tx *bolttable.Tx) (err error) {
		deleted, err = f.users.Delete(tx, k)
		return err
	}); err != nil {
		t.Fatalf("Delete %d: %v", k, err)
	}
	return deleted
}

// storedRow answers the bytes stored at the encoded key in tb.
func storedRow(t *testing.T, db *bolttable.DB, tb bolttable.TableRef, key []byte) ([]byte, bool) {
	t.Helper()
	var v []byte
	var ok bool
	view(t, db, func(r *bolttable.ReadTx) { v, ok = bolttable.StoredRow(r, tb, key) })
	return v, ok
}

func indexStored[K, V any](t *testing.T, db *bolttable.DB, ix *bolttable.Index[K, V]) []bolttable.StoredEntry {
	t.Helper()
	var out []bolttable.StoredEntry
	view(t, db, func(r *bolttable.ReadTx) { out = bolttable.IndexStored(r, ix) })
	return out
}

func fingerprintIn(t *testing.T, db *bolttable.DB, key []byte) string {
	t.Helper()
	var fp string
	view(t, db, func(r *bolttable.ReadTx) { fp = bolttable.Fingerprint(r, key) })
	return fp
}

func uniqueEntry(key string, row uint64, projection string) bolttable.StoredEntry {
	return bolttable.StoredEntry{Key: []byte(key), Value: bolttable.UniqueEntryValue(u64(row), []byte(projection))}
}

func tagEntry(tag string, row uint64) bolttable.StoredEntry {
	return bolttable.StoredEntry{Key: bolttable.NonUniqueEntryKey([]byte(tag), u64(row)), Value: []byte{}}
}

func wantEntries(t *testing.T, what string, got []bolttable.StoredEntry, want ...bolttable.StoredEntry) {
	t.Helper()
	if !slices.EqualFunc(got, want, func(a, b bolttable.StoredEntry) bool {
		return bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value)
	}) {
		t.Errorf("%s holds %q, want %q", what, got, want)
	}
}

// putThroughIndex puts row 7 into a table whose only index is by_x over
// fn, and answers the Put's error.
func putThroughIndex(t *testing.T, fn func(uint64, *user) ([]bolttable.Entry, error)) error {
	t.Helper()
	var users *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		defineIndex(t, users, "by_x", false, fn)
	})
	return update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 7, &user{Name: "seven"}) })
}

// sitedPanicLine is the line sitedPanicEntries panics on, which
// sitedPanicValue records from its caller's frame.
var sitedPanicLine int

func sitedPanicEntries(uint64, *user) ([]bolttable.Entry, error) { panic(sitedPanicValue()) }

// sitedPanicValue records its caller's line as sitedPanicLine and answers
// the value to panic with.
func sitedPanicValue() string {
	_, _, sitedPanicLine, _ = runtime.Caller(1)
	return "sited panic"
}

// TestPanicTraceStartsAtThePanickingLine pins Trace's first line to the
// panicking function, its file's base name and the line that panicked, and
// every line to "function file:line" with a base file name and no frame of
// package runtime.
func TestPanicTraceStartsAtThePanickingLine(t *testing.T) {
	err := putThroughIndex(t, sitedPanicEntries)
	pe, ok := errors.AsType[*bolttable.PanicError](err)
	if !ok {
		t.Fatalf("%v holds no *PanicError", err)
	}
	lines := strings.Split(pe.Trace, "\n")
	if pe.Error() != "panic at "+lines[0] {
		t.Errorf("PanicError.Error() = %q, want the first line %q and no value", pe.Error(), lines[0])
	}
	if want := fmt.Sprintf("%s.sitedPanicEntries pipeline_linux_test.go:%d", pkgPath, sitedPanicLine); lines[0] != want {
		t.Errorf("Trace starts %q, want %q", lines[0], want)
	}
	for _, line := range lines {
		fn, site, ok := strings.Cut(line, " ")
		file, _, hasLine := strings.Cut(site, ":")
		if !ok || !hasLine || fn == "" || strings.HasPrefix(fn, "runtime.") || strings.Contains(file, "/") {
			t.Errorf("Trace line %q is not \"function file:line\" with a base file name outside package runtime", line)
		}
	}
}

func TestExtractorBufferReuse(t *testing.T) {
	var buf []bolttable.Entry
	reused := func(_ uint64, v *user) ([]bolttable.Entry, error) {
		buf = buf[:0]
		for _, tag := range v.Tags {
			key := append([]byte(nil), tag...)
			buf = append(buf, bolttable.Entry{Key: key, Value: key})
		}
		return buf, nil
	}
	var users *bolttable.Table[uint64, user]
	var ix *bolttable.Index[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		ix = defineIndex(t, users, "by_tag", true, reused)
	})
	for _, tags := range [][]string{{"old"}, {"new"}} {
		noErr(t, update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Tags: tags}) }))
	}
	wantEntries(t, "by_tag", indexStored(t, db, ix), uniqueEntry("new", 1, "new"))
	wantClean(t, db)
}

// emptyCodec stores a user with no name as zero bytes and any other as
// its name; it appends nothing to dst for an empty one.
type emptyCodec struct{}

func (emptyCodec) Format() string { return "dev.app.empty" }

func (emptyCodec) Append(dst []byte, v *user) ([]byte, error) {
	if v.Name == "" {
		return nil, nil
	}
	return append(dst, v.Name...), nil
}

func (emptyCodec) Decode(b []byte, v *user) error {
	v.Name = string(b)
	return nil
}

func (emptyCodec) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.empty"))
}

func TestEmptyEncodingIsARow(t *testing.T) {
	var tb *bolttable.Table[uint64, user]
	var ix *bolttable.Index[uint64, user]
	var rows *bolttable.Counter[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "empties", bolttable.Uint64Key{}, emptyCodec{}, bolttable.TableOptions{ID: "app.empties"}))
		ix = defineIndex(t, tb, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte("n:" + v.Name)}}, nil
		})
		rows = defineCounter(t, tb, "rows", func(uint64, *user) (int64, error) { return 1, nil })
	})
	err := update(t, db, func(tx *bolttable.Tx) error {
		for _, name := range []string{"", "", "x", ""} {
			if err := tb.Put(tx, 1, &user{Name: name}); err != nil {
				return err
			}
		}
		for _, want := range []bool{true, false} {
			if deleted, err := tb.Delete(tx, 1); err != nil || deleted != want {
				t.Errorf("Delete = %v, %v, want %v", deleted, err, want)
			}
		}
		return tb.Put(tx, 2, &user{})
	})
	if err != nil {
		t.Fatal(err)
	}
	v, ok := storedRow(t, db, tb, u64(2))
	if !ok || v == nil || len(v) != 0 {
		t.Errorf("row 2 stored %v (%v), want a present empty value", v, ok)
	}
	if _, ok := storedRow(t, db, tb, u64(1)); ok {
		t.Error("row 1 is stored after its Delete")
	}
	wantEntries(t, "by_name", indexStored(t, db, ix), tagEntry("n:", 2))
	wantTotal(t, "rows", db, rows, 1)
	wantClean(t, db)
}

func TestDuplicateEntriesStoredOnce(t *testing.T) {
	var users *bolttable.Table[uint64, user]
	var ixs [2]*bolttable.Index[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		thrice := func(_ uint64, v *user) ([]bolttable.Entry, error) {
			e := bolttable.Entry{Key: []byte(v.Name), Value: []byte("p")}
			return []bolttable.Entry{e, e, e}, nil
		}
		ixs[0] = defineIndex(t, users, "unique", true, thrice)
		ixs[1] = defineIndex(t, users, "plain", false, thrice)
	})
	noErr(t, update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: "a"}) }))
	wantEntries(t, "unique", indexStored(t, db, ixs[0]), uniqueEntry("a", 1, "p"))
	wantEntries(t, "plain", indexStored(t, db, ixs[1]), bolttable.StoredEntry{Key: bolttable.NonUniqueEntryKey([]byte("a"), u64(1)), Value: []byte("p")})
}

func TestTwoProjectionsForOneKeyIsAFault(t *testing.T) {
	for _, unique := range []bool{true, false} {
		var users *bolttable.Table[uint64, user]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			users = usersTable(t, ns)
			defineIndex(t, users, "two", unique, func(uint64, *user) ([]bolttable.Entry, error) {
				return []bolttable.Entry{{Key: []byte("k"), Value: []byte("1")}, {Key: []byte("k"), Value: []byte("2")}}, nil
			})
		})
		err := update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: "a"}) })
		ce, ok := errors.AsType[*bolttable.CallbackError](err)
		if !ok || ce.Kind != bolttable.CallbackIndex || ce.Name != "app.users.two" {
			t.Errorf("unique %v: %v, want a *CallbackError of kind index naming app.users.two", unique, err)
		}
		if _, ok := storedRow(t, db, users, u64(1)); ok {
			t.Errorf("unique %v: the refused row is stored", unique)
		}
	}
}

// bucketWrites records the bucket of every pipeline write until the test
// ends.
func bucketWrites(t *testing.T) *[]string {
	t.Helper()
	var got []string
	t.Cleanup(bolttable.SetBucketWriteRecorder(func(b string) { got = append(got, b) }))
	return &got
}

func TestUnchangedDerivedEffectsWriteNothing(t *testing.T) {
	f := newFixture(t)
	mustPut(t, f, 1, user{Email: "a@x", Name: "a", Tags: []string{"t1"}})
	writes := bucketWrites(t)
	mustPut(t, f, 1, user{Email: "a@x", Name: "a", Tags: []string{"t1"}, Meta: map[string]string{"k": "v"}})
	if want := []string{"r"}; !slices.Equal(*writes, want) {
		t.Errorf("an update leaving every entry unchanged wrote buckets %q, want %q", *writes, want)
	}
	*writes = nil
	mustPut(t, f, 1, user{Email: "a@x", Name: "a2", Tags: []string{"t1"}, Meta: map[string]string{"k": "v"}})
	if want := []string{"r", bolttable.IndexBucketName(f.byEmail)}; !slices.Equal(*writes, want) {
		t.Errorf("an update changing one projection wrote buckets %q, want %q", *writes, want)
	}
	*writes = nil
	mustPut(t, f, 1, user{Email: "a@x", Name: "a2", Tags: []string{"t1", "t9"}, Meta: map[string]string{"k": "v"}})
	if want := []string{"r", bolttable.IndexBucketName(f.byTag), bolttable.CounterBucketName}; !slices.Equal(*writes, want) {
		t.Errorf("an update changing one weight wrote buckets %q, want %q", *writes, want)
	}
	wantTotal(t, "count", f.db, f.count, 1)
	wantTotal(t, "tags", f.db, f.tags, 2)
	wantClean(t, f.db)
}

func TestByteIdenticalPutRecordsNothing(t *testing.T) {
	t.Cleanup(bolttable.SetBatchBounds(3, time.Hour))
	f := newFixture(t)
	row := user{Email: "a@x", Name: "a", Tags: []string{"t1"}}
	mustPut(t, f, 1, row)
	commits := countCommits(t)
	before := servedID(t, f.db)
	writes := bucketWrites(t)
	mustPut(t, f, 1, row)
	same := func(tx *bolttable.Tx) error { r := row; return f.users.Put(tx, 1, &r) }
	allCommit(t, joinInOrder(t, f.db, nil, same, same, same))
	if n := commits.calls.Load(); n != 0 || len(*writes) != 0 || servedID(t, f.db) != before {
		t.Errorf("byte-identical Puts: %d engine Commit calls, bucket writes %q, transaction ID %d; want none and %d",
			n, *writes, servedID(t, f.db), before)
	}
}

func mustPutIn[K, V any](t *testing.T, db *bolttable.DB, tb *bolttable.Table[K, V], k K, v V) {
	t.Helper()
	if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, k, &v) }); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

func TestFreshDecode(t *testing.T) {
	var tb *bolttable.Table[string, user]
	var tags, meta *bolttable.Index[string, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "byname", bolttable.StringKey{}, bolttable.JSON[user](), bolttable.TableOptions{ID: "app.byname"}))
		tags = defineIndex(t, tb, "by_tag", false, func(_ string, v *user) ([]bolttable.Entry, error) {
			return tagEntries(0, v)
		})
		meta = defineIndex(t, tb, "by_meta", false, func(_ string, v *user) ([]bolttable.Entry, error) {
			out := []bolttable.Entry{}
			for k := range v.Meta {
				out = append(out, bolttable.Entry{Key: []byte(k)})
			}
			if v.Email != "" {
				out = append(out, bolttable.Entry{Key: []byte("@" + v.Email)})
			}
			return out, nil
		})
	})
	for _, k := range []string{"x", ""} {
		mustPutIn(t, db, tb, k, user{Email: "e", Tags: []string{"a", "b"}, Meta: map[string]string{"m": "1"}})
		mustPutIn(t, db, tb, k, user{Name: "n"})
	}
	if n := len(indexStored(t, db, tags)) + len(indexStored(t, db, meta)); n != 0 {
		t.Errorf("rows whose JSON omits every field left %d entries, want 0", n)
	}
	wantClean(t, db)
}

func TestKeyLimits(t *testing.T) {
	db, tb, ix := bytesFixture(t)
	key := func(n int) []byte { return bytes.Repeat([]byte{'k'}, n) }
	for _, c := range []struct {
		want error
		name string
		key  []byte
		row  user
	}{
		{bolttable.ErrEmptyKey, "an empty row key", []byte{}, user{Name: "a"}},
		{bolttable.ErrEmptyKey, "a zero-byte unique index key", key(1), user{}},
		{nil, "a 32,768-byte row key", key(32768), user{Name: "b"}},
		{bolttable.ErrTooLarge, "a 32,769-byte row key", key(32769), user{Name: "c"}},
		{nil, "a 32,768-byte unique index key", key(2), user{Name: string(key(32768))}},
		{bolttable.ErrTooLarge, "a 32,769-byte unique index key", key(3), user{Name: string(key(32769))}},
	} {
		err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, c.key, &c.row) })
		if !errors.Is(err, c.want) || (c.want == nil) != (err == nil) {
			t.Errorf("Put with %s = %v, want %v", c.name, err, c.want)
		}
		if c.name == "a zero-byte unique index key" {
			if _, ok := errors.AsType[*bolttable.CallbackError](err); !ok {
				t.Errorf("Put with %s = %v, want ErrEmptyKey inside a *CallbackError", c.name, err)
			}
		}
	}
	for _, k := range [][]byte{{}, key(32769)} {
		var deleted bool
		err := update(t, db, func(tx *bolttable.Tx) (err error) {
			if deleted, err = tb.Delete(tx, k); err != nil {
				return err
			}
			if _, found, err := tb.Get(tx.Read(), k); found || err != nil {
				t.Errorf("Get of a %d-byte key = (%v, %v), want (false, nil)", len(k), found, err)
			}
			if _, found, err := ix.Lookup(tx.Read(), k); found || err != nil {
				t.Errorf("Lookup of a %d-byte index key = (%v, %v), want (false, nil)", len(k), found, err)
			}
			return tb.Put(tx, []byte("other"), &user{Name: fmt.Sprint(len(k))})
		})
		if err != nil || deleted {
			t.Errorf("Delete of a %d-byte key = (%v, %v), want (false, nil)", len(k), deleted, err)
		}
		if _, ok := storedRow(t, db, tb, []byte("other")); !ok {
			t.Errorf("the write beside the Delete of a %d-byte key did not commit", len(k))
		}
	}
}

func TestPutOverUndecodableRowIsCorrupt(t *testing.T) {
	plain := func(t *testing.T) (*bolttable.DB, *bolttable.Table[uint64, user]) {
		var users *bolttable.Table[uint64, user]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) { users = usersTable(t, ns) })
		return db, users
	}
	indexed := func(t *testing.T) (*bolttable.DB, *bolttable.Table[uint64, user]) {
		f := newFixture(t)
		return f.db, f.users
	}
	for name, build := range map[string]func(*testing.T) (*bolttable.DB, *bolttable.Table[uint64, user]){"plain": plain, "indexed": indexed} {
		t.Run(name, func(t *testing.T) {
			db, users := build(t)
			plantRow(t, db, users, u64(1), []byte("{not json"))
			fp := fingerprintIn(t, db, u64(1))
			err := update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: "a"}) })
			wantCorrupt(t, "Put", err, bolttable.CorruptRowValue, "", fp)
			err = update(t, db, func(tx *bolttable.Tx) error { _, err := users.Delete(tx, 1); return err })
			wantCorrupt(t, "Delete", err, bolttable.CorruptRowValue, "", fp)
			if v, _ := storedRow(t, db, users, u64(1)); string(v) != "{not json" {
				t.Errorf("the undecodable row now holds %q", v)
			}
		})
	}
}

func plantRow(t *testing.T, db *bolttable.DB, tb bolttable.TableRef, key, value []byte) {
	t.Helper()
	noErr(t, update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutRawRow(tx, tb, key, value) }))
}

func wantCorrupt(t *testing.T, what string, err error, kind, index, fp string) {
	t.Helper()
	wantCorruptIn(t, what, err, "users", kind, index, fp)
}

// wantCorruptIn is wantCorrupt for a *CorruptError of table app.<table>.
func wantCorruptIn(t *testing.T, what string, err error, table, kind, index, fp string) {
	t.Helper()
	ce, ok := errors.AsType[*bolttable.CorruptError](err)
	if !ok || ce.What != kind || ce.Namespace != "app" || ce.Table != table || ce.Index != index || ce.Key != fp {
		t.Errorf("%s = %#v, want a *CorruptError %q naming app.%s index %q and key %s", what, err, kind, table, index, fp)
	}
	if errors.Is(err, bolttable.ErrConflict) {
		t.Errorf("%s = %v matches ErrConflict", what, err)
	}
}

func TestConflictHolderCheck(t *testing.T) {
	for _, c := range []struct {
		plant func(t *testing.T, f *fixture)
		name  string
		want  string
	}{
		{name: "entry naming no stored row", want: bolttable.CorruptIndexDangling, plant: func(t *testing.T, f *fixture) {
			plantEntry(t, f, "k@x", 9)
		}},
		{name: "entry naming a row that now derives another key", want: bolttable.CorruptIndexStale, plant: func(t *testing.T, f *fixture) {
			mustPut(t, f, 9, user{Email: "j@x"})
			plantEntry(t, f, "k@x", 9)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			mustPut(t, f, 1, user{Email: "a@x"})
			c.plant(t, f)
			fp := fingerprintIn(t, f.db, u64(9))
			before := servedID(t, f.db)
			for _, k := range []uint64{2, 1} {
				err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, k, &user{Email: "k@x"}) })
				wantCorrupt(t, fmt.Sprintf("Put of row %d with the planted key", k), err, c.want, "by_email", fp)
			}
			if servedID(t, f.db) != before {
				t.Error("a refused write committed")
			}
		})
	}
	t.Run("holder still derives the key", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 9, user{Email: "k@x"})
		err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: "k@x"}) })
		ce, ok := errors.AsType[*bolttable.ConflictError](err)
		if !ok || ce.Table != "app.users" || ce.Index != "app.users.by_email" || ce.Key != fingerprintIn(t, f.db, u64(9)) {
			t.Errorf("%v, want a *ConflictError naming app.users.by_email and row 9", err)
		}
	})
}

func plantEntry(t *testing.T, f *fixture, key string, row uint64) {
	t.Helper()
	noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
		return bolttable.PutIndexEntry(tx, f.byEmail, []byte(key), bolttable.UniqueEntryValue(u64(row), nil))
	}))
}

func TestDeleteWithMissingEntryRemovesNothingElse(t *testing.T) {
	setup := func(t *testing.T) *fixture {
		f := newFixture(t)
		mustPut(t, f, 1, user{Email: "k@x", Name: "a"})
		noErr(t, update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.DeleteIndexEntry(tx, f.byEmail, []byte("k@x")) }))
		mustPut(t, f, 2, user{Email: "k@x", Name: "b"})
		return f
	}
	t.Run("Delete", func(t *testing.T) {
		f := setup(t)
		mustDelete(t, f, 1)
		wantEntries(t, "by_email", indexStored(t, f.db, f.byEmail), uniqueEntry("k@x", 2, "b"))
		wantClean(t, f.db)
	})
	t.Run("Put away from the key", func(t *testing.T) {
		f := setup(t)
		mustPut(t, f, 1, user{Email: "j@x", Name: "a"})
		wantEntries(t, "by_email", indexStored(t, f.db, f.byEmail), uniqueEntry("j@x", 1, "a"), uniqueEntry("k@x", 2, "b"))
		wantClean(t, f.db)
	})
	t.Run("Put keeping the key with another projection", func(t *testing.T) {
		f := setup(t)
		err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Email: "k@x", Name: "a2"}) })
		if _, ok := errors.AsType[*bolttable.ConflictError](err); !ok {
			t.Errorf("%v, want a *ConflictError", err)
		}
	})
	t.Run("unreadable entry", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 1, user{Email: "k@x", Name: "a"})
		noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
			return bolttable.PutIndexEntry(tx, f.byEmail, []byte("k@x"), []byte{0x7f})
		}))
		mustDelete(t, f, 1)
		wantEntries(t, "by_email", indexStored(t, f.db, f.byEmail), bolttable.StoredEntry{Key: []byte("k@x"), Value: []byte{0x7f}})
	})
	t.Run("non-unique", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 1, user{Tags: []string{"t"}})
		mustPut(t, f, 2, user{Tags: []string{"t"}})
		noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
			return bolttable.DeleteIndexEntry(tx, f.byTag, bolttable.NonUniqueEntryKey([]byte("t"), u64(1)))
		}))
		mustDelete(t, f, 1)
		wantEntries(t, "by_tag", indexStored(t, f.db, f.byTag), tagEntry("t", 2))
		wantClean(t, f.db)
	})
}

// keepKey appends into dst and keeps the slice it returned, which the
// test rewrites after Put returns.
type keepKey struct{ kept *[]byte }

func (keepKey) Format() string { return "dev.app.keep-key" }

func (c keepKey) AppendKey(dst []byte, k uint64) []byte {
	*c.kept = binary.BigEndian.AppendUint64(dst, k)
	return *c.kept
}

func (keepKey) ParseKey(b []byte) (uint64, error) { return binary.BigEndian.Uint64(b), nil }

// keepValue appends a user's JSON into dst and keeps the result.
type keepValue struct{ kept *[]byte }

func (keepValue) Format() string { return "dev.app.keep-value" }

func (c keepValue) Append(dst []byte, v *user) ([]byte, error) {
	b, err := json.Marshal(v)
	*c.kept = append(dst, b...)
	return *c.kept, err
}

func (keepValue) Decode(b []byte, v *user) error { return json.Unmarshal(b, v) }

func (keepValue) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.keep"))
}

// sharedKey and sharedValue return one internal buffer they rewrite on
// every call.
type sharedKey struct{ buf *[]byte }

func (sharedKey) Format() string { return "dev.app.shared-key" }

func (c sharedKey) AppendKey(_ []byte, k uint64) []byte {
	*c.buf = binary.BigEndian.AppendUint64((*c.buf)[:0], k)
	return *c.buf
}

func (sharedKey) ParseKey(b []byte) (uint64, error) { return binary.BigEndian.Uint64(b), nil }

type sharedValue struct{ buf *[]byte }

func (sharedValue) Format() string { return "dev.app.shared-value" }

func (c sharedValue) Append(_ []byte, v *user) ([]byte, error) {
	b, err := json.Marshal(v)
	*c.buf = append((*c.buf)[:0], b...)
	return *c.buf, err
}

func (sharedValue) Decode(b []byte, v *user) error { return json.Unmarshal(b, v) }

func (sharedValue) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.shared"))
}

func TestCodecBufferOwnership(t *testing.T) {
	rows := map[uint64]user{1: {Email: "a@x", Name: "a"}, 2: {Email: "b@x", Name: "b"}}
	t.Run("codecs that keep dst", func(t *testing.T) {
		keptKey, keptValue := new([]byte), new([]byte)
		ownership(t, keepKey{keptKey}, keepValue{keptValue}, rows, func() {
			for _, b := range []*[]byte{keptKey, keptValue} {
				for i := range *b {
					(*b)[i] = 0xEE
				}
			}
		})
	})
	t.Run("codecs that share one buffer", func(t *testing.T) {
		ownership(t, sharedKey{new([]byte)}, sharedValue{new([]byte)}, rows, func() {})
	})
}

func ownership(t *testing.T, kc bolttable.KeyCodec[uint64], vc bolttable.Codec[user], rows map[uint64]user, scribble func()) {
	t.Helper()
	var tb *bolttable.Table[uint64, user]
	var ix *bolttable.Index[uint64, user]
	var names *bolttable.Counter[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "codecs", kc, vc, bolttable.TableOptions{ID: "app.codecs"}))
		ix = defineIndex(t, tb, "by_email", true, emailEntries)
		names = defineCounter(t, tb, "names", func(_ uint64, v *user) (int64, error) { return int64(len(v.Name)), nil })
	})
	noErr(t, update(t, db, func(tx *bolttable.Tx) error {
		for _, k := range []uint64{1, 2} {
			v := rows[k]
			if err := tb.Put(tx, k, &v); err != nil {
				return err
			}
			scribble()
		}
		return nil
	}))
	for k, v := range rows {
		want, _ := json.Marshal(v)
		if got, ok := storedRow(t, db, tb, u64(k)); !ok || !bytes.Equal(got, want) {
			t.Errorf("row %d holds %q (%v), want %q", k, got, ok, want)
		}
	}
	wantEntries(t, "by_email", indexStored(t, db, ix), uniqueEntry("a@x", 1, "a"), uniqueEntry("b@x", 2, "b"))
	wantTotal(t, "names", db, names, 2)
	wantClean(t, db)
}

// refusingCodec writes a user's JSON and refuses every decode, its own
// bytes included.
type refusingCodec struct{}

func (refusingCodec) Format() string { return "dev.app.refusing" }

func (refusingCodec) Append(dst []byte, v *user) ([]byte, error) {
	b, err := json.Marshal(v)
	return append(dst, b...), err
}

func (refusingCodec) Decode([]byte, *user) error { return errors.New("refused") }

func (refusingCodec) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.refusing"))
}

// located is a row whose Secret JSON never stores and whose When an
// extractor reads in its location.
type located struct {
	When   time.Time `json:"when"`
	Secret string    `json:"-"`
}

func putOverMarkedRow(t *testing.T, marker string, logger *slog.Logger) error {
	f := loggedFixture(t, logger)
	plantRow(t, f.db, f.users, u64(1), []byte(`{"name":`+marker))
	return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "a"}) })
}

func indexFailsOnMarkedValue(t *testing.T, marker string, logger *slog.Logger, fail func(v *user) error) error {
	o := storeOptions()
	o.Logger = logger
	var users *bolttable.Table[uint64, user]
	db, _ := createWith(t, o, func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		defineIndex(t, users, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) { return nil, fail(v) })
	})
	return update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: marker}) })
}

func conflictOnMarkedKey(t *testing.T, marker string, logger *slog.Logger) error {
	f := loggedFixture(t, logger)
	mustPut(t, f, 1, user{Email: marker})
	return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: marker}) })
}

func danglingMarkedEntry(t *testing.T, marker string, logger *slog.Logger) error {
	f := loggedFixture(t, logger)
	noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
		return bolttable.PutIndexEntry(tx, f.byEmail, []byte(marker), bolttable.UniqueEntryValue([]byte(marker), []byte(marker)))
	}))
	return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: marker}) })
}

// TestFingerprintIsKeyedPerFile reaches each file's key through a write's
// *CorruptError: one key in two files gives two fingerprints, and one
// file before and after a reopen gives one.
func TestFingerprintIsKeyedPerFile(t *testing.T) {
	corruptKey := func(f *fixture) string {
		err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{}) })
		ce, ok := errors.AsType[*bolttable.CorruptError](err)
		if !ok {
			t.Fatalf("%v, want a *CorruptError", err)
		}
		return ce.Key
	}
	a, b := newFixture(t), newFixture(t)
	for _, f := range []*fixture{a, b} {
		plantRow(t, f.db, f.users, u64(1), []byte("{"))
	}
	fa, fb := corruptKey(a), corruptKey(b)
	if fa == fb || len(fa) != 16 || len(fb) != 16 {
		t.Errorf("one key in two files gives fingerprints %q and %q, want two of 16 hex digits", fa, fb)
	}
	noErr(t, a.db.Close(closeContext(t)))
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	reopened := &fixture{path: a.path}
	declareFixture(t, reopened, ns)
	db, err := bolttable.Open(t.Context(), a.path, s, storeOptions())
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, db)
	reopened.db = db
	if got := corruptKey(reopened); got != fa {
		t.Errorf("one key in one file gives %q after a reopen, %q before", got, fa)
	}
}

func TestWriteToMissingBucketIsCorrupt(t *testing.T) {
	for _, c := range []struct {
		bucket func(f *fixture) string
		name   string
		index  string
	}{
		{name: "rows", bucket: func(*fixture) string { return "r" }},
		{name: "unique index", index: "by_email", bucket: func(f *fixture) string { return bolttable.IndexBucketName(f.byEmail) }},
		{name: "non-unique index", index: "by_tag", bucket: func(f *fixture) string { return bolttable.IndexBucketName(f.byTag) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			mustPut(t, f, 1, user{Email: "a@x"})
			noErr(t, update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.DeleteTableBucket(tx, f.users, c.bucket(f)) }))
			before := servedID(t, f.db)
			err := update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Name: "b"}) })
			wantCorrupt(t, "Put", err, bolttable.CorruptMissing, c.index, "")
			err = update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err })
			wantCorrupt(t, "Delete", err, bolttable.CorruptMissing, c.index, "")
			if servedID(t, f.db) != before {
				t.Error("a write to a table missing a bucket committed")
			}
		})
	}
}

// TestDerivedEffectsFromTheStoredRow: index and counter functions see the row
// as a read would answer it, never the caller's key and value.
func TestDerivedEffectsFromTheStoredRow(t *testing.T) {
	var tb *bolttable.Table[string, located]
	var ix *bolttable.Index[string, located]
	var secret *bolttable.Counter[string, located]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		lower := bolttable.OrderedKey("dev.app.lower",
			func(dst []byte, k string) []byte { return ordkey.AppendString(dst, strings.ToLower(k)) },
			func(r *ordkey.Reader) (string, error) { return r.ReadString() })
		tb = bolttable.Must(bolttable.DefineTable(ns, "named", lower, bolttable.JSON[located](), bolttable.TableOptions{ID: "app.named"}))
		ix = defineIndex(t, tb, "seen", false, func(k string, v *located) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(k + "|" + v.Secret + "|" + v.When.Format("MST"))}}, nil
		})
		secret = defineCounter(t, tb, "secret", func(_ string, v *located) (int64, error) { return int64(len(v.Secret)), nil })
	})
	// A named zone no host uses: JSON keeps only its offset.
	mustPutIn(t, db, tb, "MiXed", located{When: time.Date(2026, 12, 10, 21, 0, 0, 0, time.FixedZone("Away", 3*3600+1800)), Secret: "hidden"})
	got := indexStored(t, db, ix)
	if len(got) != 1 || !bytes.HasPrefix(got[0].Key, []byte("mixed||+0330\x00")) {
		t.Errorf("the index holds %q, want one entry of the stored row", got)
	}
	wantTotal(t, "a weight from a field the codec does not store", db, secret, 0)
	wantClean(t, db)
	noErr(t, update(t, db, func(tx *bolttable.Tx) error { _, err := tb.Delete(tx, "mixed"); return err }))
	wantEntries(t, "the index after the Delete", indexStored(t, db, ix))
	wantClean(t, db)
}

func TestPutRefusesBytesItsCodecCannotRead(t *testing.T) {
	var tb *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "refusing", bolttable.Uint64Key{}, refusingCodec{}, bolttable.TableOptions{ID: "app.refusing"}))
		defineIndex(t, tb, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
		})
	})
	if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 1, &user{Name: "a"}) }); err == nil {
		t.Error("a Put through a value codec refusing its own bytes answered nil")
	}
	if _, ok := storedRow(t, db, tb, u64(1)); ok {
		t.Error("the refused row is stored")
	}
}

func loggedFixture(t *testing.T, logger *slog.Logger) *fixture {
	t.Helper()
	o := storeOptions()
	o.Logger = logger
	return fixtureWith(t, o)
}
