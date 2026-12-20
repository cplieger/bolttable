package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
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
			for i, ch := range got {
				if err := await(t, ch, "a member"); err != nil {
					t.Errorf("member %d = %v", i, err)
				}
			}
		}},
	)
	callbackErrorCases = append(callbackErrorCases,
		callbackErrorCase{name: "index returns an error", run: func(t *testing.T) (callbackWant, error) {
			appErr := errors.New("app refuses")
			fp, err := putThroughIndex(t, func(uint64, *user) ([]bolttable.Entry, error) { return nil, fmt.Errorf("wrapped: %w", appErr) })
			return callbackWant{cause: appErr, kind: bolttable.CallbackIndex, name: "app.users.by_x", key: fp}, err
		}},
		callbackErrorCase{name: "index panics", run: func(t *testing.T) (callbackWant, error) {
			fp, err := putThroughIndex(t, panickingEntries)
			return callbackWant{value: "index panic", firstLine: pkgPath + ".panickingEntries", kind: bolttable.CallbackIndex, name: "app.users.by_x", key: fp}, err
		}},
		callbackErrorCase{name: "index dereferences nil", run: func(t *testing.T) (callbackWant, error) {
			fp, err := putThroughIndex(t, nilEntries)
			return callbackWant{firstLine: pkgPath + ".nilEntries", kind: bolttable.CallbackIndex, name: "app.users.by_x", key: fp}, err
		}},
		callbackErrorCase{name: "index re-panics from a deferred recover", run: func(t *testing.T) (callbackWant, error) {
			fp, err := putThroughIndex(t, repanicEntries)
			return callbackWant{value: errRepanic, firstLine: pkgPath + ".repanicEntries.func1", kind: bolttable.CallbackIndex, name: "app.users.by_x", key: fp}, err
		}},
	)
	diagnosticsCases = append(diagnosticsCases, diagnosticsCase{name: "index error quoting the old row", run: indexDiagnostics})
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{name: "Put over an undecodable marked row", run: putOverMarkedRow},
		storedBytesCase{name: "Delete of an undecodable marked row", run: deleteMarkedRow},
		storedBytesCase{name: "Put whose index refuses a marked value", run: indexRefusesMarkedValue},
		storedBytesCase{name: "Put conflicting on a marked index key", run: conflictOnMarkedKey},
		storedBytesCase{name: "Put over a dangling entry under a marked key", run: danglingMarkedEntry},
	)
	fingerprintCases = append(fingerprintCases, fingerprintCase{name: "write errors over two files and a reopen", run: fingerprintWriteArm})
}

const pkgPath = "github.com/cplieger/bolttable/v2_test"

func update(t *testing.T, db *bolttable.DB, fn func(tx *bolttable.Tx) error) error {
	t.Helper()
	return returns(t, "the Update", func() error { return db.Update(t.Context(), fn) })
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
// fn, and answers row 7's fingerprint with the Put's error.
func putThroughIndex(t *testing.T, fn func(uint64, *user) ([]bolttable.Entry, error)) (fp string, err error) {
	t.Helper()
	var users *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		defineIndex(t, users, "by_x", false, fn)
	})
	err = update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 7, &user{Name: "seven"}) })
	return fingerprintIn(t, db, u64(7)), err
}

func panickingEntries(uint64, *user) ([]bolttable.Entry, error) { panic("index panic") }

func nilEntries(_ uint64, v *user) ([]bolttable.Entry, error) {
	var m *map[string]string
	return []bolttable.Entry{{Key: []byte((*m)[v.Name])}}, nil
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
	_, err := putThroughIndex(t, sitedPanicEntries)
	pe, ok := errors.AsType[*bolttable.PanicError](err)
	if !ok {
		t.Fatalf("%v holds no *PanicError", err)
	}
	lines := strings.Split(pe.Trace, "\n")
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

var errRepanic = errors.New("re-panicked")

func repanicEntries(uint64, *user) ([]bolttable.Entry, error) {
	defer func() {
		if v := recover(); v != nil {
			panic(fmt.Errorf("%w: %v", errRepanic, v))
		}
	}()
	panic("first")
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
		if err := update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Tags: tags}) }); err != nil {
			t.Fatal(err)
		}
	}
	wantEntries(t, "by_tag", indexStored(t, db, ix), uniqueEntry("new", 1, "new"))
	wantClean(t, db)
}

// emptyCodec stores a user with no name as zero bytes and any other as
// its name; it appends nothing to dst for an empty one.
type emptyCodec struct{}

func (emptyCodec) Format() string   { return "dev.app.empty" }
func (emptyCodec) Revision() string { return "1" }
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
		var err error
		tb, err = bolttable.DefineTable(ns, 'e', "empties", bolttable.Uint64Key{}, emptyCodec{}, bolttable.TableOptions{ID: "app.empties"})
		if err != nil {
			t.Fatal(err)
		}
		ix = defineIndex(t, tb, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte("n:" + v.Name)}}, nil
		})
		rows = defineCounter(t, tb, "rows", func(uint64, *user) (int64, error) { return 1, nil })
	})
	var steps []string
	err := update(t, db, func(tx *bolttable.Tx) error {
		if err := tb.Put(tx, 1, &user{}); err != nil {
			return err
		}
		if err := tb.Put(tx, 1, &user{}); err != nil {
			return err
		}
		if err := tb.Put(tx, 1, &user{Name: "x"}); err != nil {
			return err
		}
		if err := tb.Put(tx, 1, &user{}); err != nil {
			return err
		}
		deleted, err := tb.Delete(tx, 1)
		steps = append(steps, fmt.Sprint("delete ", deleted))
		if err != nil {
			return err
		}
		deleted, err = tb.Delete(tx, 1)
		steps = append(steps, fmt.Sprint("delete ", deleted))
		if err != nil {
			return err
		}
		return tb.Put(tx, 2, &user{})
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"delete true", "delete false"}; !slices.Equal(steps, want) {
		t.Errorf("Deletes answered %v, want %v", steps, want)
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
	if err := update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: "a"}) }); err != nil {
		t.Fatal(err)
	}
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
	syncs := countSyncs(t, f.path)
	before := servedID(t, f.db)
	writes := bucketWrites(t)
	mustPut(t, f, 1, row)
	same := func(tx *bolttable.Tx) error { r := row; return f.users.Put(tx, 1, &r) }
	for i, ch := range joinInOrder(t, f.db, nil, same, same, same) {
		if err := await(t, ch, "a member"); err != nil {
			t.Errorf("member %d = %v", i, err)
		}
	}
	if n, _, _ := syncs.counts(); n != 0 || len(*writes) != 0 || servedID(t, f.db) != before {
		t.Errorf("byte-identical Puts: %d engine Commit calls, bucket writes %q, transaction ID %d; want none and %d",
			n, *writes, servedID(t, f.db), before)
	}
}

func TestManyEntriesPerRow(t *testing.T) {
	const n = 10000
	var users *bolttable.Table[uint64, user]
	var ix *bolttable.Index[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		ix = defineIndex(t, users, "by_tag", false, tagEntries)
	})
	tags := make([]string, n)
	for i := range tags {
		tags[i] = fmt.Sprintf("tag-%05d", i)
	}
	mustPutIn(t, db, users, 1, user{Tags: tags})
	mustPutIn(t, db, users, 2, user{Tags: []string{"other"}})
	if got := len(indexStored(t, db, ix)); got != n+1 {
		t.Errorf("by_tag holds %d entries, want %d", got, n+1)
	}
	wantClean(t, db)
	if err := update(t, db, func(tx *bolttable.Tx) error { _, err := users.Delete(tx, 1); return err }); err != nil {
		t.Fatal(err)
	}
	wantEntries(t, "by_tag", indexStored(t, db, ix), tagEntry("other", 2))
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
		var err error
		tb, err = bolttable.DefineTable(ns, 's', "byname", bolttable.StringKey{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.byname"})
		if err != nil {
			t.Fatal(err)
		}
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

// limitFixture is a table keyed by BytesKey with a unique index whose
// key is the row's Name, a zero-byte one included.
func limitFixture(t *testing.T) (*bolttable.DB, *bolttable.Table[[]byte, user]) {
	t.Helper()
	var tb *bolttable.Table[[]byte, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		tb, err = bolttable.DefineTable(ns, 'b', "bykey", bolttable.BytesKey{}, bolttable.JSON[user](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.bykey"})
		if err != nil {
			t.Fatal(err)
		}
		defineIndex(t, tb, "by_name", true, func(_ []byte, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
		})
	})
	return db, tb
}

func TestKeyLimits(t *testing.T) {
	db, tb := limitFixture(t)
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
	if err := update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutRawRow(tx, tb, key, value) }); err != nil {
		t.Fatal(err)
	}
}

func wantCorrupt(t *testing.T, what string, err error, kind bolttable.CorruptWhat, index, fp string) {
	t.Helper()
	wantCorruptIn(t, what, err, "users", kind, index, fp)
}

// wantCorruptIn is wantCorrupt for a *CorruptError of table app.<table>.
func wantCorruptIn(t *testing.T, what string, err error, table string, kind bolttable.CorruptWhat, index, fp string) {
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
		want  bolttable.CorruptWhat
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
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		return bolttable.PutIndexEntry(tx, f.byEmail, []byte(key), bolttable.UniqueEntryValue(u64(row), nil))
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteWithMissingEntryRemovesNothingElse(t *testing.T) {
	setup := func(t *testing.T) *fixture {
		f := newFixture(t)
		mustPut(t, f, 1, user{Email: "k@x", Name: "a"})
		if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.DeleteIndexEntry(tx, f.byEmail, []byte("k@x")) }); err != nil {
			t.Fatal(err)
		}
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
		if err := update(t, f.db, func(tx *bolttable.Tx) error {
			return bolttable.PutIndexEntry(tx, f.byEmail, []byte("k@x"), []byte{0x7f})
		}); err != nil {
			t.Fatal(err)
		}
		mustDelete(t, f, 1)
		wantEntries(t, "by_email", indexStored(t, f.db, f.byEmail), bolttable.StoredEntry{Key: []byte("k@x"), Value: []byte{0x7f}})
	})
	t.Run("non-unique", func(t *testing.T) {
		f := newFixture(t)
		mustPut(t, f, 1, user{Tags: []string{"t"}})
		mustPut(t, f, 2, user{Tags: []string{"t"}})
		if err := update(t, f.db, func(tx *bolttable.Tx) error {
			return bolttable.DeleteIndexEntry(tx, f.byTag, bolttable.NonUniqueEntryKey([]byte("t"), u64(1)))
		}); err != nil {
			t.Fatal(err)
		}
		mustDelete(t, f, 1)
		wantEntries(t, "by_tag", indexStored(t, f.db, f.byTag), tagEntry("t", 2))
		wantClean(t, f.db)
	})
}

// keepKey appends into dst and keeps the slice it returned, which the
// test rewrites after Put returns.
type keepKey struct{ kept *[]byte }

func (keepKey) Format() string   { return "dev.app.keep-key" }
func (keepKey) Revision() string { return "1" }
func (c keepKey) AppendKey(dst []byte, k uint64) []byte {
	*c.kept = binary.BigEndian.AppendUint64(dst, k)
	return *c.kept
}
func (keepKey) ParseKey(b []byte) (uint64, error) { return binary.BigEndian.Uint64(b), nil }

// keepValue appends a user's JSON into dst and keeps the result.
type keepValue struct{ kept *[]byte }

func (keepValue) Format() string   { return "dev.app.keep-value" }
func (keepValue) Revision() string { return "1" }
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

func (sharedKey) Format() string   { return "dev.app.shared-key" }
func (sharedKey) Revision() string { return "1" }
func (c sharedKey) AppendKey(_ []byte, k uint64) []byte {
	*c.buf = binary.BigEndian.AppendUint64((*c.buf)[:0], k)
	return *c.buf
}
func (sharedKey) ParseKey(b []byte) (uint64, error) { return binary.BigEndian.Uint64(b), nil }

type sharedValue struct{ buf *[]byte }

func (sharedValue) Format() string   { return "dev.app.shared-value" }
func (sharedValue) Revision() string { return "1" }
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
	t.Run("which encoders are copied", func(t *testing.T) {
		var kept []byte
		ordered := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.ordered"},
			func(dst []byte, k uint64) []byte { kept = ordkey.AppendUint64(dst, k); return kept },
			func(r *ordkey.Reader) (uint64, error) { return r.ReadUint64() })
		jsonUser := bolttable.JSON[user](bolttable.JSONOptions{})
		for _, c := range []struct {
			put  func(t *testing.T) error
			name string
			want []string
		}{
			{copiedPut(bolttable.Uint64Key{}, uint64(1), jsonUser), "Uint64Key and JSON", nil},
			{copiedPut(bolttable.BytesKey{}, []byte("k"), jsonUser), "BytesKey", nil},
			{copiedPut(bolttable.StringKey{}, "k", jsonUser), "StringKey", nil},
			{copiedPut(bolttable.Int64Key{}, int64(-1), jsonUser), "Int64Key", nil},
			{copiedPut(bolttable.TimeKey{}, time.Unix(5, 0), jsonUser), "TimeKey", nil},
			{copiedPut(ordered, uint64(1), jsonUser), "OrderedKey", []string{"key"}},
			{copiedPut(keepKey{new([]byte)}, uint64(1), keepValue{new([]byte)}), "app codecs", []string{"key", "value"}},
		} {
			var copies []string
			restore := bolttable.SetCodecCopyRecorder(func(which string) { copies = append(copies, which) })
			t.Cleanup(restore)
			err := c.put(t)
			restore()
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if !slices.Equal(copies, c.want) {
				t.Errorf("%s: the pipeline copied %q, want %q", c.name, copies, c.want)
			}
		}
		if len(kept) == 0 {
			t.Error("the OrderedKey's appendKey never ran")
		}
	})
}

// copiedPut answers a Put of k into a fresh store over the two codecs.
func copiedPut[K any](kc bolttable.KeyCodec[K], k K, vc bolttable.Codec[user]) func(t *testing.T) error {
	return func(t *testing.T) error {
		var tb *bolttable.Table[K, user]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			var err error
			if tb, err = bolttable.DefineTable(ns, 'c', "codecs", kc, vc, bolttable.TableOptions{ID: "app.codecs"}); err != nil {
				t.Fatal(err)
			}
		})
		return update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, k, &user{Name: "n"}) })
	}
}

func ownership(t *testing.T, kc bolttable.KeyCodec[uint64], vc bolttable.Codec[user], rows map[uint64]user, scribble func()) {
	t.Helper()
	var tb *bolttable.Table[uint64, user]
	var ix *bolttable.Index[uint64, user]
	var names *bolttable.Counter[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if tb, err = bolttable.DefineTable(ns, 'c', "codecs", kc, vc, bolttable.TableOptions{ID: "app.codecs"}); err != nil {
			t.Fatal(err)
		}
		ix = defineIndex(t, tb, "by_email", true, emailEntries)
		names = defineCounter(t, tb, "names", func(_ uint64, v *user) (int64, error) { return int64(len(v.Name)), nil })
	})
	if err := update(t, db, func(tx *bolttable.Tx) error {
		for _, k := range []uint64{1, 2} {
			v := rows[k]
			if err := tb.Put(tx, k, &v); err != nil {
				return err
			}
			scribble()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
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

func (refusingCodec) Format() string   { return "dev.app.refusing" }
func (refusingCodec) Revision() string { return "1" }
func (refusingCodec) Append(dst []byte, v *user) ([]byte, error) {
	b, err := json.Marshal(v)
	return append(dst, b...), err
}
func (refusingCodec) Decode([]byte, *user) error { return errors.New("refused") }
func (refusingCodec) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.refusing"))
}

// failingCodec refuses to encode.
type failingCodec struct{ refusingCodec }

func (failingCodec) Append([]byte, *user) ([]byte, error) { return nil, errors.New("cannot encode") }

// located is a row whose Secret JSON never stores and whose When an
// extractor reads in its location.
type located struct {
	When   time.Time `json:"when"`
	Secret string    `json:"-"`
	Name   string    `json:"name"`
}

func TestCanonicalMatchesStoredRow(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}
	when := time.Date(2026, 12, 10, 21, 0, 0, 0, paris)
	value := located{When: when, Secret: "s", Name: "Ann"}
	lower := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.lower"},
		func(dst []byte, k string) []byte { return ordkey.AppendString(dst, strings.ToLower(k)) },
		func(r *ordkey.Reader) (string, error) { return r.ReadString() })
	jsonLocated := bolttable.JSON[located](bolttable.JSONOptions{})
	canonicalCase(t, "Uint64Key", bolttable.Uint64Key{}, uint64(7), jsonLocated, value)
	canonicalCase(t, "BytesKey", bolttable.BytesKey{}, []byte("k"), jsonLocated, value)
	canonicalCase(t, "StringKey", bolttable.StringKey{}, "Key", jsonLocated, value)
	canonicalCase(t, "Int64Key", bolttable.Int64Key{}, int64(-3), jsonLocated, value)
	canonicalCase(t, "TimeKey in a location", bolttable.TimeKey{}, when, jsonLocated, value)
	canonicalCase(t, "OrderedKey that lowercases", lower, "MiXed", jsonLocated, value)
	canonicalCase(t, "app codecs", keepKey{new([]byte)}, uint64(9), bolttable.Codec[located](locatedApp{}), value)

	for _, c := range []struct {
		vc   bolttable.Codec[user]
		name string
		key  []byte
	}{
		{failingCodec{}, "a codec error", []byte("k")},
		{bolttable.JSON[user](bolttable.JSONOptions{}), "an over-limit key", bytes.Repeat([]byte{1}, 32769)},
		{bolttable.JSON[user](bolttable.JSONOptions{}), "an empty key", []byte{}},
		{refusingCodec{}, "a value codec refusing its own bytes", []byte("k")},
	} {
		var tb *bolttable.Table[[]byte, user]
		db, path := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			var err error
			if tb, err = bolttable.DefineTable(ns, 'r', "refusals", bolttable.BytesKey{}, c.vc, bolttable.TableOptions{ID: "app.refusals"}); err != nil {
				t.Fatal(err)
			}
		})
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		_, _, canErr := tb.Canonical(c.key, &user{Name: "n"})
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before, after) {
			t.Errorf("%s: Canonical changed the file (%v)", c.name, err)
		}
		putErr := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, c.key, &user{Name: "n"}) })
		if putErr == nil || canErr == nil || putErr.Error() != canErr.Error() {
			t.Errorf("%s: Canonical answered %v, Put %v; want the same refusal", c.name, canErr, putErr)
		}
	}
}

// locatedApp is an app codec for located.
type locatedApp struct{}

func (locatedApp) Format() string   { return "dev.app.located" }
func (locatedApp) Revision() string { return "1" }
func (locatedApp) Append(dst []byte, v *located) ([]byte, error) {
	b, err := json.Marshal(v)
	return append(dst, b...), err
}
func (locatedApp) Decode(b []byte, v *located) error { return json.Unmarshal(b, v) }
func (locatedApp) Schema() bolttable.Descriptor {
	return bolttable.Must(bolttable.OpaqueDescriptor("dev.app.located"))
}

// canonicalCase checks that Canonical(k, v), called with no transaction
// open, is the key ParseKey reads from the stored key and the value Decode
// reads from the stored value after a Put of k and v.
func canonicalCase[K any](t *testing.T, name string, kc bolttable.KeyCodec[K], k K, vc bolttable.Codec[located], v located) {
	t.Helper()
	var tb *bolttable.Table[K, located]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if tb, err = bolttable.DefineTable(ns, 'c', "canon", kc, vc, bolttable.TableOptions{ID: "app.canon"}); err != nil {
			t.Fatal(err)
		}
	})
	ck, cv, err := tb.Canonical(k, &v)
	if err != nil {
		t.Fatalf("%s: Canonical: %v", name, err)
	}
	if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, k, &v) }); err != nil {
		t.Fatal(err)
	}
	encoded := kc.AppendKey(nil, k)
	stored, ok := storedRow(t, db, tb, encoded)
	if !ok {
		t.Fatalf("%s: no row at the encoded key", name)
	}
	wantKey, err := kc.ParseKey(slices.Clone(encoded))
	if err != nil {
		t.Fatal(err)
	}
	var wantValue located
	if err := vc.Decode(stored, &wantValue); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(kc.AppendKey(nil, ck), kc.AppendKey(nil, wantKey)) || fmt.Sprint(ck) != fmt.Sprint(wantKey) {
		t.Errorf("%s: Canonical key %v, want the stored key %v", name, ck, wantKey)
	}
	if cv == nil || !cv.When.Equal(wantValue.When) || cv.When.Location().String() != wantValue.When.Location().String() ||
		cv.Secret != wantValue.Secret || cv.Name != wantValue.Name {
		t.Errorf("%s: Canonical value %+v, want the stored value %+v", name, cv, wantValue)
	}
}

func TestDerivedEffectsFromCanonicalRow(t *testing.T) {
	var byName *bolttable.Table[string, located]
	var byTime *bolttable.Table[time.Time, located]
	var secret, name, hour *bolttable.Index[string, located]
	var whenIx *bolttable.Index[time.Time, located]
	var secretW *bolttable.Counter[string, located]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		lower := bolttable.OrderedKey(bolttable.OrderedKeyOptions{Format: "dev.app.lower"},
			func(dst []byte, k string) []byte { return ordkey.AppendString(dst, strings.ToLower(k)) },
			func(r *ordkey.Reader) (string, error) { return r.ReadString() })
		if byName, err = bolttable.DefineTable(ns, 'n', "named", lower, bolttable.JSON[located](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.named"}); err != nil {
			t.Fatal(err)
		}
		if byTime, err = bolttable.DefineTable(ns, 't', "timed", bolttable.TimeKey{}, bolttable.JSON[located](bolttable.JSONOptions{}), bolttable.TableOptions{ID: "app.timed"}); err != nil {
			t.Fatal(err)
		}
		secret = defineIndex(t, byName, "by_secret", false, func(_ string, v *located) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte("s:" + v.Secret)}}, nil
		})
		name = defineIndex(t, byName, "by_key", false, func(k string, _ *located) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte("k:" + k)}}, nil
		})
		hour = defineIndex(t, byName, "by_hour", false, func(_ string, v *located) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.When.Format("15 MST"))}}, nil
		})
		secretW = defineCounter(t, byName, "secret", func(_ string, v *located) (int64, error) { return int64(len(v.Secret)), nil })
		whenIx = defineIndex(t, byTime, "by_zone", false, func(k time.Time, _ *located) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(k.Location().String())}}, nil
		})
	})
	// A named zone no host uses: encoding/json keeps only its offset, so
	// the stored row reads back in a location named by none (time.Parse).
	when := time.Date(2026, 12, 10, 21, 0, 0, 0, time.FixedZone("Away", 3*3600+1800))
	v := located{When: when, Secret: "hidden", Name: "n"}
	var stored located
	if b, err := json.Marshal(v); err != nil || json.Unmarshal(b, &stored) != nil {
		t.Fatal(err)
	}
	storedHour := stored.When.Format("15 MST")
	if storedHour == when.Format("15 MST") {
		t.Fatalf("the stored row's hour %q equals the caller's, so the test tells nothing apart", storedHour)
	}
	mustPutIn(t, db, byName, "MiXed", v)
	mustPutIn(t, db, byTime, when, v)
	wantClean(t, db)
	wantTotal(t, "a weight from a field the codec does not store", db, secretW, 0)
	for _, c := range []struct {
		ix   *bolttable.Index[string, located]
		name string
		key  string
	}{{secret, "by_secret", "s:"}, {name, "by_key", "k:mixed"}, {hour, "by_hour", storedHour}} {
		got := indexStored(t, db, c.ix)
		if len(got) != 1 || !bytes.HasPrefix(got[0].Key, []byte(c.key+"\x00")) {
			t.Errorf("%s holds %q, want one entry under %q", c.name, got, c.key)
		}
	}
	if got := indexStored(t, db, whenIx); len(got) != 1 || !bytes.HasPrefix(got[0].Key, []byte("UTC\x00")) {
		t.Errorf("by_zone holds %q, want one entry under the stored key's location UTC", got)
	}
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if _, err := byName.Delete(tx, "mixed"); err != nil {
			return err
		}
		_, err := byTime.Delete(tx, when)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, ix := range []*bolttable.Index[string, located]{secret, name, hour} {
		if got := indexStored(t, db, ix); len(got) != 0 {
			t.Errorf("an index holds %q after the Delete", got)
		}
	}
	wantTotal(t, "secret after the Delete", db, secretW, 0)
	wantClean(t, db)

	var refusing *bolttable.Table[uint64, user]
	rdb, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		var err error
		if refusing, err = bolttable.DefineTable(ns, 'r', "refusing", bolttable.Uint64Key{}, refusingCodec{}, bolttable.TableOptions{ID: "app.refusing"}); err != nil {
			t.Fatal(err)
		}
		defineIndex(t, refusing, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
		})
	})
	before := servedID(t, rdb)
	if err := update(t, rdb, func(tx *bolttable.Tx) error { return refusing.Put(tx, 1, &user{Name: "a"}) }); err == nil {
		t.Error("a Put through a value codec refusing its own bytes answered nil")
	}
	if servedID(t, rdb) != before {
		t.Error("the refused write committed")
	}
}

func indexDiagnostics(t *testing.T) ([]error, []string) {
	rec, logger := newRecorder()
	appErr := errors.New("app")
	var users *bolttable.Table[uint64, user]
	o := storeOptions()
	o.Logger = logger
	db, _ := createWith(t, o, func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		defineIndex(t, users, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) {
			if v.Name == storedMarker {
				return nil, fmt.Errorf("old row %q: %w", v.Name, appErr)
			}
			return nil, nil
		})
	})
	if err := update(t, db, func(tx *bolttable.Tx) error {
		return bolttable.PutRawRow(tx, users, u64(1), []byte(`{"name":"`+storedMarker+`"}`))
	}); err != nil {
		t.Fatal(err)
	}
	err := update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: "new"}) })
	if !errors.Is(err, appErr) {
		t.Errorf("%v does not reach the index function's error", err)
	}
	var logged []string
	for _, r := range rec.all() {
		logged = append(logged, r.Message)
		for _, v := range attrs(r) {
			logged = append(logged, v.String())
		}
	}
	return []error{err}, logged
}

// markedStore is newFixture under o.
func markedStore(t *testing.T, o bolttable.Options) *fixture { return fixtureWith(t, o) }

func putOverMarkedRow(t *testing.T, marker string, logger *slog.Logger) error {
	o := storeOptions()
	o.Logger = logger
	f := markedStore(t, o)
	plantRow(t, f.db, f.users, u64(1), []byte(`{"name":`+marker))
	return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, &user{Name: "a"}) })
}

func deleteMarkedRow(t *testing.T, marker string, logger *slog.Logger) error {
	o := storeOptions()
	o.Logger = logger
	f := markedStore(t, o)
	plantRow(t, f.db, f.users, u64(1), []byte(`{"name":`+marker))
	return update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.users.Delete(tx, 1); return err })
}

func indexRefusesMarkedValue(t *testing.T, marker string, logger *slog.Logger) error {
	o := storeOptions()
	o.Logger = logger
	var users *bolttable.Table[uint64, user]
	db, _ := createWith(t, o, func(ns *bolttable.Namespace) {
		users = usersTable(t, ns)
		defineIndex(t, users, "by_name", false, func(_ uint64, v *user) ([]bolttable.Entry, error) {
			return nil, fmt.Errorf("refused setting %q", v.Name)
		})
	})
	return update(t, db, func(tx *bolttable.Tx) error { return users.Put(tx, 1, &user{Name: marker}) })
}

func conflictOnMarkedKey(t *testing.T, marker string, logger *slog.Logger) error {
	o := storeOptions()
	o.Logger = logger
	f := markedStore(t, o)
	mustPut(t, f, 1, user{Email: marker})
	return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: marker}) })
}

func danglingMarkedEntry(t *testing.T, marker string, logger *slog.Logger) error {
	o := storeOptions()
	o.Logger = logger
	f := markedStore(t, o)
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		return bolttable.PutIndexEntry(tx, f.byEmail, []byte(marker), bolttable.UniqueEntryValue([]byte(marker), []byte(marker)))
	}); err != nil {
		t.Fatal(err)
	}
	return update(t, f.db, func(tx *bolttable.Tx) error { return f.users.Put(tx, 2, &user{Email: marker}) })
}

// fingerprintWriteArm reaches each file's key through a write's
// *CorruptError: one key in two files gives two fingerprints, and one
// file before and after a reopen gives one.
func fingerprintWriteArm(t *testing.T) {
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
	if fa == fb || !fingerprintForm.MatchString(fa) || !fingerprintForm.MatchString(fb) {
		t.Errorf("one key in two files gives fingerprints %q and %q, want two of 16 hex digits", fa, fb)
	}
	if err := returns(t, "the store's Close", func() error { return a.db.Close(closeContext(t)) }); err != nil {
		t.Fatal(err)
	}
	s := mustSchema(t, "app")
	ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
	reopened := &fixture{path: a.path}
	declareFixture(t, reopened, ns)
	db, err := returns2(t, "Open", func() (*bolttable.DB, error) { return bolttable.Open(t.Context(), a.path, s, storeOptions()) })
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
			if err := update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.DeleteTableBucket(tx, f.users, c.bucket(f)) }); err != nil {
				t.Fatal(err)
			}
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

func TestPutAdmits(t *testing.T) {
	f := newFixture(t)
	other := newFixture(t)
	for _, c := range []struct {
		fn   func(tx *bolttable.Tx) error
		want error
		name string
	}{
		{name: "a nil value", want: bolttable.ErrMisuse, fn: func(tx *bolttable.Tx) error { return f.users.Put(tx, 1, nil) }},
		{name: "another schema's table", want: bolttable.ErrMisuse, fn: func(tx *bolttable.Tx) error { return other.users.Put(tx, 1, &user{}) }},
		{name: "a Delete of another schema's table", want: bolttable.ErrMisuse, fn: func(tx *bolttable.Tx) error { _, err := other.users.Delete(tx, 1); return err }},
	} {
		if err := update(t, f.db, c.fn); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
	var kept *bolttable.Tx
	if err := update(t, f.db, func(tx *bolttable.Tx) error { kept = tx; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.users.Put(kept, 1, &user{}); !errors.Is(err, bolttable.ErrTxDone) {
		t.Errorf("Put on an ended transaction = %v, want ErrTxDone", err)
	}
	if _, err := f.users.Delete(kept, 1); !errors.Is(err, bolttable.ErrTxDone) {
		t.Errorf("Delete on an ended transaction = %v, want ErrTxDone", err)
	}
	if _, ok := storedRow(t, f.db, f.users, u64(1)); ok {
		t.Error("a refused Put stored its row")
	}
}
