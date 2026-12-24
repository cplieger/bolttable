package bolttable_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/ordkey"
)

func init() {
	storedBytesCases = append(storedBytesCases,
		storedBytesCase{name: "Scan of an undecodable marked row", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRow(t, f.db, f.users, u64(1), []byte(`{"name":`+marker))
			_, err := scanUsers(t, f, bolttable.Range{})
			return err
		}},
		storedBytesCase{name: "Scan of a marked unparsable row key", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRow(t, f.db, f.users, []byte(marker), []byte("{}"))
			_, err := scanUsers(t, f, bolttable.Range{})
			return err
		}},
		storedBytesCase{name: "Lookup of an entry naming a marked row key", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := newFixture(t)
			plantRawEntry(t, f, f.byEmail, []byte("x@x"), bolttable.UniqueEntryValue([]byte(marker), nil))
			_, _, err := lookup(t, f, []byte("x@x"))
			return err
		}},
		storedBytesCase{name: "Index.Row of a marked stale entry", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			f := seeded(t)
			plantEntry(t, f, marker, 1)
			_, _, err := indexRow(t, f, f.byEmail, bolttable.IndexHit[uint64]{IndexKey: []byte(marker), RowKey: 1})
			return err
		}},
		storedBytesCase{name: "ParseKey of a marked key", run: func(t *testing.T, marker string, _ *slog.Logger) error {
			_, err := newFixture(t).users.ParseKey([]byte(marker))
			return err
		}},
	)
}

// seeded is a fixture holding seedRows.
func seeded(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	for k, v := range seedRows {
		mustPut(t, f, k, v)
	}
	return f
}

func getUser(t *testing.T, f *fixture, k uint64) (v user, found bool, err error) {
	t.Helper()
	err = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, found, err = f.users.Get(r, k)
		return err
	})
	return v, found, err
}

// scanUsers answers the keys a Scan of users over rg visited.
func scanUsers(t *testing.T, f *fixture, rg bolttable.Range) ([]uint64, error) {
	t.Helper()
	var keys []uint64
	err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return f.users.Scan(r, rg, func(k uint64, _ *user) (bool, error) {
			keys = append(keys, k)
			return true, nil
		})
	})
	return keys, err
}

func lookup(t *testing.T, f *fixture, key []byte) (hit bolttable.IndexHit[uint64], found bool, err error) {
	t.Helper()
	err = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		hit, found, err = f.byEmail.Lookup(r, key)
		return err
	})
	return hit, found, err
}

func scanIndex(t *testing.T, f *fixture, ix *bolttable.Index[uint64, user], rg bolttable.Range) ([]bolttable.IndexHit[uint64], error) {
	t.Helper()
	var hits []bolttable.IndexHit[uint64]
	err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		return ix.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
			hits = append(hits, h)
			return true, nil
		})
	})
	return hits, err
}

func indexRow(t *testing.T, f *fixture, ix *bolttable.Index[uint64, user], hit bolttable.IndexHit[uint64]) (v user, found bool, err error) {
	t.Helper()
	err = f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
		v, found, err = ix.Row(r, hit)
		return err
	})
	return v, found, err
}

// plantRawEntry writes value at the stored key in ix's bucket.
func plantRawEntry(t *testing.T, f *fixture, ix *bolttable.Index[uint64, user], key, value []byte) {
	t.Helper()
	noErr(t, update(t, f.db, func(tx *bolttable.Tx) error { return bolttable.PutIndexEntry(tx, ix, key, value) }))
}

// read is one call that reads users, and what it answered beside its error:
// the rows or entries it visited, or a total.
type read struct {
	call func(r *bolttable.ReadTx, f *fixture) (visited int, err error)
	name string
}

func one(found bool, err error) (int, error) {
	if found {
		return 1, err
	}
	return 0, err
}

func readGet(k uint64) read {
	return read{name: "Get", call: func(r *bolttable.ReadTx, f *fixture) (int, error) {
		_, found, err := f.users.Get(r, k)
		return one(found, err)
	}}
}

func readScan() read {
	return read{name: "Scan", call: func(r *bolttable.ReadTx, f *fixture) (n int, err error) {
		err = f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { n++; return true, nil })
		return n, err
	}}
}

func readLookup(key string) read {
	return read{name: "Lookup", call: func(r *bolttable.ReadTx, f *fixture) (int, error) {
		_, found, err := f.byEmail.Lookup(r, []byte(key))
		return one(found, err)
	}}
}

func byEmail(f *fixture) *bolttable.Index[uint64, user] { return f.byEmail }

func byTag(f *fixture) *bolttable.Index[uint64, user] { return f.byTag }

func readIndex(ix func(*fixture) *bolttable.Index[uint64, user]) read {
	return read{name: "Index.Scan", call: func(r *bolttable.ReadTx, f *fixture) (n int, err error) {
		err = ix(f).Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { n++; return true, nil })
		return n, err
	}}
}

func readRow(ix func(*fixture) *bolttable.Index[uint64, user], key string, k uint64) read {
	return read{name: "Index.Row", call: func(r *bolttable.ReadTx, f *fixture) (int, error) {
		_, found, err := ix(f).Row(r, bolttable.IndexHit[uint64]{IndexKey: []byte(key), RowKey: k})
		return one(found, err)
	}}
}

func readTotal() read {
	return read{name: "Counter.Total", call: func(r *bolttable.ReadTx, f *fixture) (int, error) { n, err := f.count.Total(r); return int(n), err }}
}

// TestReadsNameTheDamage: a read that meets damage answers a *CorruptError
// that names the place, and nothing beside it that could pass for an answer.
func TestReadsNameTheDamage(t *testing.T) {
	bad := []byte{1, 2, 3} // no uint64 key
	row := func(k uint64, v string) func(*bolttable.Tx, *fixture) error {
		return func(tx *bolttable.Tx, f *fixture) error { return bolttable.PutRawRow(tx, f.users, u64(k), []byte(v)) }
	}
	entry := func(ix func(*fixture) *bolttable.Index[uint64, user], key, value []byte) func(*bolttable.Tx, *fixture) error {
		return func(tx *bolttable.Tx, f *fixture) error { return bolttable.PutIndexEntry(tx, ix(f), key, value) }
	}
	nestedEntry := func(ix func(*fixture) *bolttable.Index[uint64, user], key []byte) func(*bolttable.Tx, *fixture) error {
		return func(tx *bolttable.Tx, f *fixture) error { return bolttable.PutNestedIndexBucket(tx, ix(f), key) }
	}
	noBucket := func(ix func(*fixture) *bolttable.Index[uint64, user]) func(*bolttable.Tx, *fixture) error {
		return func(tx *bolttable.Tx, f *fixture) error {
			name := "r"
			if ix != nil {
				name = bolttable.IndexBucketName(ix(f))
			}
			return bolttable.DeleteTableBucket(tx, f.users, name)
		}
	}
	unique := func(key []byte) []byte { return bolttable.UniqueEntryValue(key, nil) }
	tagged := func(tag string, key []byte) []byte { return bolttable.NonUniqueEntryKey([]byte(tag), key) }
	for _, c := range []struct {
		name   string
		damage func(*bolttable.Tx, *fixture) error
		reads  []read
		index  string
		what   string
		key    []byte // the stored key the error names
		rowKey bool   // which it also holds
	}{
		{"a row that does not decode", row(1, "{"), []read{readGet(1), readScan(), readRow(byEmail, "a@x", 1)}, "", bolttable.CorruptRowValue, u64(1), true},
		{
			"a bucket where a row should be", func(tx *bolttable.Tx, f *fixture) error { return bolttable.PutNestedBucket(tx, f.users, u64(1)) },
			[]read{readGet(1), readScan()},
			"", bolttable.CorruptRowValue, u64(1), true,
		},
		{
			"a row key that does not parse", func(tx *bolttable.Tx, f *fixture) error {
				return bolttable.PutRawRow(tx, f.users, []byte{0}, []byte("{}"))
			},
			[]read{readScan()},
			"", bolttable.CorruptRowKey,
			[]byte{0},
			false,
		},
		{
			"a unique entry that does not split", entry(byEmail, []byte("A@x"), []byte{0x80}),
			[]read{readLookup("A@x"), readIndex(byEmail), readRow(byEmail, "A@x", 9)},
			"by_email", bolttable.CorruptIndexEntry, nil, false,
		},
		{
			"a unique entry of a row key that does not parse", entry(byEmail, []byte("A@x"), unique(bad)),
			[]read{readLookup("A@x"), readIndex(byEmail), readRow(byEmail, "A@x", 9)},
			"by_email", bolttable.CorruptIndexRowKey, bad, false,
		},
		{"a unique entry of no row", entry(byEmail, []byte("A@x"), unique(u64(9))), []read{readRow(byEmail, "A@x", 9)}, "by_email", bolttable.CorruptIndexDangling, u64(9), false},
		{"a unique entry its row does not give", entry(byEmail, []byte("A@x"), unique(u64(1))), []read{readRow(byEmail, "A@x", 1)}, "by_email", bolttable.CorruptIndexStale, u64(1), false},
		{"a bucket where a unique entry should be", nestedEntry(byEmail, []byte("A@x")), []read{readLookup("A@x")}, "by_email", bolttable.CorruptIndexEntry, nil, false},
		{"an entry that does not split", entry(byTag, []byte("a1"), []byte{}), []read{readIndex(byTag)}, "by_tag", bolttable.CorruptIndexEntry, nil, false},
		{"an entry of a row key that does not parse", entry(byTag, tagged("a1", bad), []byte{}), []read{readIndex(byTag)}, "by_tag", bolttable.CorruptIndexRowKey, bad, false},
		{"an entry of no row", entry(byTag, tagged("a1", u64(9)), []byte{}), []read{readRow(byTag, "a1", 9)}, "by_tag", bolttable.CorruptIndexDangling, u64(9), false},
		{"an entry its row does not give", entry(byTag, tagged("a1", u64(1)), []byte{}), []read{readRow(byTag, "a1", 1)}, "by_tag", bolttable.CorruptIndexStale, u64(1), false},
		{"a bucket where an entry should be", nestedEntry(byTag, tagged("a1", u64(1))), []read{readIndex(byTag), readRow(byTag, "a1", 1)}, "by_tag", bolttable.CorruptIndexEntry, nil, false},
		{
			"a total of one byte", func(tx *bolttable.Tx, f *fixture) error { return bolttable.PutStoredTotal(tx, f.count, []byte{1}) },
			[]read{readTotal()},
			"count", bolttable.CorruptTotal, nil, false,
		},
		{"no bucket of rows", noBucket(nil), []read{readGet(1), readScan(), readRow(byEmail, "a@x", 1)}, "", bolttable.CorruptMissing, nil, false},
		{"no bucket of an index", noBucket(byEmail), []read{readLookup("a@x"), readIndex(byEmail), readRow(byEmail, "a@x", 1)}, "by_email", bolttable.CorruptMissing, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := seeded(t)
			noErr(t, update(t, f.db, func(tx *bolttable.Tx) error { return c.damage(tx, f) }))
			fp := ""
			if c.key != nil {
				fp = fingerprintIn(t, f.db, c.key)
			}
			for _, rd := range c.reads {
				var n int
				var err error
				view(t, f.db, func(r *bolttable.ReadTx) { n, err = rd.call(r, f) })
				wantCorrupt(t, rd.name, err, c.what, c.index, fp)
				if ce, ok := errors.AsType[*bolttable.CorruptError](err); ok && bytes.Equal(ce.RowKey, c.key) != (c.rowKey || c.key == nil) {
					t.Errorf("%s: RowKey = %x, want the key %v", rd.name, ce.RowKey, c.rowKey)
				}
				if n != 0 {
					t.Errorf("%s answered %d beside its error", rd.name, n)
				}
			}
		})
	}
}

// TestNestedBucketUnderACodecOfAnyBytes: emptyCodec decodes any bytes, so
// only the check for a nested bucket can refuse the key.
func TestNestedBucketUnderACodecOfAnyBytes(t *testing.T) {
	var tb *bolttable.Table[uint64, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "empties", bolttable.Uint64Key{}, emptyCodec{}, bolttable.TableOptions{ID: "app.empties"}))
	})
	noErr(t, update(t, db, func(tx *bolttable.Tx) error { return bolttable.PutNestedBucket(tx, tb, u64(1)) }))
	fp := fingerprintIn(t, db, u64(1))
	view(t, db, func(r *bolttable.ReadTx) {
		_, found, err := tb.Get(r, 1)
		wantCorruptIn(t, "Get", err, "empties", bolttable.CorruptRowValue, "", fp)
		if found {
			t.Error("Get answered found beside its error")
		}
		wantCorruptIn(t, "Scan", tb.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { return true, nil }), "empties", bolttable.CorruptRowValue, "", fp)
	})
	err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 1, &user{Name: "x"}) })
	wantCorruptIn(t, "Put", err, "empties", bolttable.CorruptRowValue, "", fp)
}

// TestReadFaultsAreNoAbsence: a page the engine cannot read is an error of
// every read, never a missing row.
func TestReadFaultsAreNoAbsence(t *testing.T) {
	f := seeded(t)
	for _, fault := range []struct {
		name   string
		inject func()
		want   error
	}{
		{"an engine panic", func() { panic("injected engine fault") }, bolttable.ErrInvalidFile},
		{"a memory fault", memoryFault, bolttable.ErrReadFault},
	} {
		restore := bolttable.SetEngineReadFault(fault.inject)
		t.Cleanup(restore)
		for _, rd := range []read{readGet(1), readScan(), readLookup("a@x"), readIndex(byTag), readRow(byEmail, "a@x", 1), readTotal()} {
			var n int
			var err error
			view(t, f.db, func(r *bolttable.ReadTx) { n, err = rd.call(r, f) })
			if !errors.Is(err, fault.want) || n != 0 {
				t.Errorf("%s under %s = %d, %v, want %v alone", rd.name, fault.name, n, err, fault.want)
			}
		}
		restore()
	}
}

// bytesFixture is a table keyed by BytesKey with a unique index by_name
// whose key is the row's Name.
func bytesFixture(t *testing.T) (*bolttable.DB, *bolttable.Table[[]byte, user], *bolttable.Index[[]byte, user]) {
	t.Helper()
	var tb *bolttable.Table[[]byte, user]
	var ix *bolttable.Index[[]byte, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "bykey", bolttable.BytesKey{}, bolttable.JSON[user](), bolttable.TableOptions{ID: "app.bykey"}))
		ix = defineIndex(t, tb, "by_name", true, func(_ []byte, v *user) ([]bolttable.Entry, error) {
			return []bolttable.Entry{{Key: []byte(v.Name)}}, nil
		})
	})
	return db, tb, ix
}

// rangeKeys are TestScanRanges' stored keys, in byte order.
var rangeKeys = [][]byte{
	[]byte("a"), []byte("ab"), []byte("abc"), []byte("b"), []byte("ba"), []byte("c"),
	{0xff},
	{0xff, 0xff},
	{0xff, 0xff, 0x00},
}

func TestScanRanges(t *testing.T) {
	db, tb, _ := bytesFixture(t)
	err := update(t, db, func(tx *bolttable.Tx) error {
		for i, k := range rangeKeys {
			if err := tb.Put(tx, k, &user{Name: fmt.Sprint(i)}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		rg   bolttable.Range
		name string
	}{
		{name: "the zero Range"},
		{name: "Prefix alone", rg: bolttable.Range{Prefix: []byte("a")}},
		{name: "From alone", rg: bolttable.Range{From: []byte("ab")}},
		{name: "To alone", rg: bolttable.Range{To: []byte("b")}},
		{name: "From and To", rg: bolttable.Range{From: []byte("ab"), To: []byte("ba")}},
		{name: "Prefix with a From below it", rg: bolttable.Range{Prefix: []byte("b"), From: []byte("a")}},
		{name: "Prefix with a From inside it", rg: bolttable.Range{Prefix: []byte("a"), From: []byte("abb")}},
		{name: "Prefix with a From above it", rg: bolttable.Range{Prefix: []byte("a"), From: []byte("b")}},
		{name: "From equal to To", rg: bolttable.Range{From: []byte("b"), To: []byte("b")}},
		{name: "From above To", rg: bolttable.Range{From: []byte("c"), To: []byte("a")}},
		{name: "a Prefix of all 0xff bytes", rg: bolttable.Range{Prefix: []byte{0xff, 0xff}}},
		{name: "Exact", rg: bolttable.Exact([]byte("ab"))},
		{name: "Exact of an absent key", rg: bolttable.Exact([]byte("aa"))},
	} {
		for _, reverse := range []bool{false, true} {
			rg := c.rg
			rg.Reverse = reverse
			want := selected(rangeKeys, c.rg)
			if reverse {
				slices.Reverse(want)
			}
			var got [][]byte
			err := db.View(t.Context(), func(r *bolttable.ReadTx) error {
				return tb.Scan(r, rg, func(k []byte, _ *user) (bool, error) {
					got = append(got, k)
					return true, nil
				})
			})
			if err != nil || !slices.EqualFunc(got, want, bytes.Equal) {
				t.Errorf("%s (reverse %v) = %q, %v, want %q", c.name, reverse, got, err, want)
			}
		}
	}
}

// selected is the keys of sorted a Range selects, in order, from its doc:
// keys that start with Prefix, at or above From, below To.
func selected(sorted [][]byte, rg bolttable.Range) [][]byte {
	var out [][]byte
	for _, k := range sorted {
		if bytes.HasPrefix(k, rg.Prefix) && (rg.From == nil || bytes.Compare(k, rg.From) >= 0) && (rg.To == nil || bytes.Compare(k, rg.To) < 0) {
			out = append(out, k)
		}
	}
	return out
}

func TestScanResumesExactly(t *testing.T) {
	f := newFixture(t)
	const n = 7
	for k := uint64(1); k <= n; k++ {
		mustPut(t, f, k, user{Email: fmt.Sprintf("e%d@x", k), Tags: []string{"t" + string(u64(k))}})
	}
	pageRows := func(rg bolttable.Range) (keys []uint64) {
		view(t, f.db, func(r *bolttable.ReadTx) {
			if err := f.users.Scan(r, rg, func(k uint64, _ *user) (bool, error) {
				keys = append(keys, k)
				return len(keys) < 2, nil
			}); err != nil {
				t.Error(err)
			}
		})
		return keys
	}
	pageHits := func(ix *bolttable.Index[uint64, user], rg bolttable.Range) (hits []bolttable.IndexHit[uint64]) {
		view(t, f.db, func(r *bolttable.ReadTx) {
			if err := ix.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
				hits = append(hits, h)
				return len(hits) < 2, nil
			}); err != nil {
				t.Error(err)
			}
		})
		return hits
	}
	for _, reverse := range []bool{false, true} {
		var seen []uint64
		rg := bolttable.Range{Reverse: reverse}
		for page := pageRows(rg); len(page) > 0; page = pageRows(rg) {
			seen = append(seen, page...)
			rg = resume(rg, u64(page[len(page)-1]))
		}
		wantEachOnce(t, fmt.Sprintf("the table (reverse %v)", reverse), seen, n)
		for _, ix := range []*bolttable.Index[uint64, user]{f.byEmail, f.byTag} {
			var rows []uint64
			rg := bolttable.Range{Reverse: reverse}
			for page := pageHits(ix, rg); len(page) > 0; page = pageHits(ix, rg) {
				for _, h := range page {
					rows = append(rows, h.RowKey)
				}
				rg = resume(rg, page[len(page)-1].IndexKey)
			}
			wantEachOnce(t, fmt.Sprintf("an index (reverse %v)", reverse), rows, n)
		}
	}
}

// resume is Range's resume rule after the key last visited.
func resume(rg bolttable.Range, last []byte) bolttable.Range {
	if rg.Reverse {
		rg.To = bytes.Clone(last)
	} else {
		rg.From = append(bytes.Clone(last), 0)
	}
	return rg
}

func wantEachOnce(t *testing.T, what string, got []uint64, n uint64) {
	t.Helper()
	sorted := slices.Sorted(slices.Values(got))
	want := make([]uint64, 0, n)
	for k := uint64(1); k <= n; k++ {
		want = append(want, k)
	}
	if !slices.Equal(sorted, want) {
		t.Errorf("paging %s visited %v, want each of 1..%d once", what, got, n)
	}
}

func TestNonUniqueIndexOrder(t *testing.T) {
	var tb *bolttable.Table[uint64, []string]
	var ix *bolttable.Index[uint64, []string]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "pairs", bolttable.Uint64Key{}, bolttable.JSON[[]string](), bolttable.TableOptions{ID: "app.pairs"}))
		ix = defineIndex(t, tb, "by_key", false, func(_ uint64, v *[]string) ([]bolttable.Entry, error) {
			out := make([]bolttable.Entry, 0, len(*v))
			for _, s := range *v {
				out = append(out, bolttable.Entry{Key: []byte(s)})
			}
			return out, nil
		})
	})
	rows := map[uint64][]string{1: {"a"}, 2: {"ab", "a\x00"}, 3: {"a"}, 4: {"b"}}
	err := update(t, db, func(tx *bolttable.Tx) error {
		for k, v := range rows {
			if err := tb.Put(tx, k, &v); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	scan := func(rg bolttable.Range) (got []string) {
		view(t, db, func(r *bolttable.ReadTx) {
			if err := ix.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
				got = append(got, fmt.Sprintf("%q/%d", h.IndexKey, h.RowKey))
				return true, nil
			}); err != nil {
				t.Error(err)
			}
		})
		return got
	}
	want := []string{`"a"/1`, `"a"/3`, `"a\x00"/2`, `"ab"/2`, `"b"/4`}
	if got := scan(bolttable.Range{}); !slices.Equal(got, want) {
		t.Errorf("forward = %v, want %v", got, want)
	}
	reversed := slices.Clone(want)
	slices.Reverse(reversed)
	if got := scan(bolttable.Range{Reverse: true}); !slices.Equal(got, reversed) {
		t.Errorf("reverse = %v, want %v", got, reversed)
	}
	for _, c := range []struct {
		rg   bolttable.Range
		want []string
		name string
	}{
		{name: "Exact of a", rg: bolttable.Exact([]byte("a")), want: []string{`"a"/1`, `"a"/3`}},
		{name: "Exact of a reversed", rg: bolttable.Range{From: []byte("a"), To: []byte("a\x00"), Reverse: true}, want: []string{`"a"/3`, `"a"/1`}},
		{name: "Prefix a", rg: bolttable.Range{Prefix: []byte("a")}, want: want[:4]},
		{name: "From a\\x00", rg: bolttable.Range{From: []byte("a\x00")}, want: want[2:]},
		{name: "To ab", rg: bolttable.Range{To: []byte("ab")}, want: want[:3]},
		{name: "Prefix a\\x00", rg: bolttable.Range{Prefix: []byte("a\x00")}, want: want[2:3]},
	} {
		if got := scan(c.rg); !slices.Equal(got, c.want) {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestScanInWriteSeesItsWrites(t *testing.T) {
	for _, c := range []struct {
		name    string
		reverse bool
		at, new uint64 // the row that writes, and the row it adds ahead
		want    []uint64
	}{{"forward", false, 2, 10, []uint64{1, 2, 4, 5, 10}}, {"reverse", true, 4, 0, []uint64{5, 4, 2, 1, 0}}} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			for k := uint64(1); k <= 5; k++ {
				mustPut(t, f, k, user{Name: "n"})
			}
			var got []uint64
			noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
				return f.users.Scan(tx.Read(), bolttable.Range{Reverse: c.reverse}, func(k uint64, _ *user) (bool, error) {
					got = append(got, k)
					if k != c.at {
						return true, nil
					}
					_, err := f.users.Delete(tx, 3)
					return true, errors.Join(err, f.users.Put(tx, c.new, &user{Name: "new"}), f.users.Put(tx, k, &user{Name: "rewritten"}))
				})
			}))
			if !slices.Equal(got, c.want) {
				t.Errorf("visited %v, want %v", got, c.want)
			}
		})
	}
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprintf("a cascade parent deleted (reverse %v)", reverse), func(t *testing.T) {
			f := newFixture(t)
			for k := uint64(1); k <= 3; k++ {
				mustPut(t, f, k, user{})
				for _, n := range []string{"x", "y"} {
					mustPutIn(t, f.db, f.notes, append(u64(k), n...), user{})
				}
			}
			var got []string
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				return f.notes.Scan(tx.Read(), bolttable.Range{Reverse: reverse}, func(k []byte, _ *user) (bool, error) {
					got = append(got, fmt.Sprintf("%d%s", k[7], k[8:]))
					_, err := f.users.Delete(tx, 2)
					return true, err
				})
			})
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"1x", "1y", "3x", "3y"}
			if reverse {
				want = []string{"3y", "3x", "1y", "1x"}
			}
			if !slices.Equal(got, want) {
				t.Errorf("visited %v, want %v", got, want)
			}
		})
	}
}

func TestIndexScanMeetsMovedEntryAgain(t *testing.T) {
	f := newFixture(t)
	for k, e := range map[uint64]string{1: "a@x", 2: "b@x", 3: "c@x"} {
		mustPut(t, f, k, user{Email: e})
	}
	visits := map[uint64]int{}
	noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
		return f.byEmail.Scan(tx.Read(), bolttable.Range{}, func(h bolttable.IndexHit[uint64]) (bool, error) {
			visits[h.RowKey]++
			if h.RowKey != 1 || visits[1] > 1 {
				return true, nil
			}
			return true, f.users.Put(tx, 1, &user{Email: "z@x"})
		})
	}))
	if visits[1] != 2 || visits[2] != 1 || visits[3] != 1 {
		t.Errorf("visits = %v, want row 1 twice and rows 2 and 3 once", visits)
	}
}

func TestScanValuesAreFresh(t *testing.T) {
	f := newFixture(t)
	mustPut(t, f, 1, user{Name: "a", Email: "a@x", Tags: []string{"t1"}, Meta: map[string]string{"k": "v"}})
	mustPut(t, f, 2, user{Email: "b@x"})
	var kept []*user
	view(t, f.db, func(r *bolttable.ReadTx) {
		if err := f.users.Scan(r, bolttable.Range{}, func(_ uint64, v *user) (bool, error) {
			kept = append(kept, v)
			return true, nil
		}); err != nil {
			t.Error(err)
		}
	})
	if len(kept) != 2 || kept[0] == kept[1] {
		t.Fatalf("Scan passed %v, want two distinct values", kept)
	}
	if kept[0].Name != "a" || len(kept[0].Tags) != 1 || kept[0].Meta["k"] != "v" {
		t.Errorf("row 1 kept %+v, want its own fields", *kept[0])
	}
	if kept[1].Name != "" || kept[1].Tags != nil || kept[1].Meta != nil {
		t.Errorf("row 2 kept %+v, want no field of row 1", *kept[1])
	}
	hits, err := scanIndex(t, f, f.byEmail, bolttable.Range{})
	if err != nil || len(hits) != 2 {
		t.Fatalf("Index.Scan = %v, %v", hits, err)
	}
	hits[0].IndexKey[0], hits[0].Proj[0] = 'z', 'z'
	hit, found, err := lookup(t, f, []byte("a@x"))
	if err != nil || !found || string(hit.IndexKey) != "a@x" || string(hit.Proj) != "a" {
		t.Errorf("after changing a hit, Lookup = %+v, %v, %v, want the stored entry", hit, found, err)
	}
	if hits[1].Proj != nil {
		t.Errorf("an empty projection reads %q, want nil", hits[1].Proj)
	}
}

func TestLookup(t *testing.T) {
	f := seeded(t)
	hit, found, err := lookup(t, f, []byte("a@x"))
	if err != nil || !found || hit.RowKey != 1 || string(hit.IndexKey) != "a@x" || string(hit.Proj) != "a" {
		t.Fatalf("Lookup = %+v, %v, %v, want row 1's entry", hit, found, err)
	}
	hit.IndexKey[0], hit.Proj[0] = 'z', 'z'
	if again, _, _ := lookup(t, f, []byte("a@x")); string(again.IndexKey) != "a@x" || string(again.Proj) != "a" {
		t.Errorf("after changing a hit, Lookup = %+v, want the stored entry", again)
	}
	if _, found, err := lookup(t, f, []byte("none@x")); found || err != nil {
		t.Errorf("Lookup of an absent key = %v, %v, want (false, nil)", found, err)
	}
	var lerr error
	view(t, f.db, func(r *bolttable.ReadTx) { _, _, lerr = f.byTag.Lookup(r, []byte("t1")) })
	wantMisuse(t, "Lookup on a non-unique index", lerr, "by_tag")
}

func TestIndexRow(t *testing.T) {
	t.Run("a hit whose row produces it", func(t *testing.T) {
		f := seeded(t)
		for _, c := range []struct {
			ix  *bolttable.Index[uint64, user]
			key string
		}{{f.byEmail, "a@x"}, {f.byTag, "t2"}} {
			v, found, err := indexRow(t, f, c.ix, bolttable.IndexHit[uint64]{IndexKey: []byte(c.key), RowKey: 1})
			if err != nil || !found || v.Email != "a@x" {
				t.Errorf("Row of %s = %+v, %v, %v, want row 1", c.key, v, found, err)
			}
		}
	})
	t.Run("the transaction's own writes", func(t *testing.T) {
		f := seeded(t)
		err := update(t, f.db, func(tx *bolttable.Tx) error {
			r := tx.Read()
			wantGone := func(what string, ix *bolttable.Index[uint64, user], hit bolttable.IndexHit[uint64]) {
				if _, found, err := ix.Row(r, hit); found || err != nil {
					t.Errorf("Row after %s = %v, %v, want (false, nil)", what, found, err)
				}
			}
			deleted, _, _ := f.byEmail.Lookup(r, []byte("b@x"))
			if _, err := f.users.Delete(tx, 2); err != nil {
				return err
			}
			wantGone("the delete of its row", f.byEmail, deleted)
			moved, _, _ := f.byEmail.Lookup(r, []byte("a@x"))
			if err := f.users.Put(tx, 1, &user{Email: "a2@x", Tags: []string{"t9"}}); err != nil {
				return err
			}
			wantGone("its row moved the entry", f.byEmail, moved)
			wantGone("its row moved a non-unique entry", f.byTag, bolttable.IndexHit[uint64]{IndexKey: []byte("t1"), RowKey: 1})
			holder, _, _ := f.byEmail.Lookup(r, []byte("a2@x"))
			if _, err := f.users.Delete(tx, 1); err != nil {
				return err
			}
			if err := f.users.Put(tx, 3, &user{Email: "a2@x"}); err != nil {
				return err
			}
			wantGone("another row took its value", f.byEmail, holder)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestReadsNeverPoison(t *testing.T) {
	f := seeded(t)
	plantRow(t, f.db, f.users, u64(7), []byte("{"))
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		if _, _, err := f.users.Get(tx.Read(), 7); !errors.Is(err, bolttable.ErrCorrupt) {
			t.Errorf("Get of an undecodable row = %v, want ErrCorrupt", err)
		}
		if _, _, err := f.byTag.Lookup(tx.Read(), []byte("t1")); !errors.Is(err, bolttable.ErrMisuse) {
			t.Errorf("Lookup on a non-unique index = %v, want ErrMisuse", err)
		}
		if err := tx.Err(); err != nil {
			t.Errorf("Tx.Err = %v after the failed reads, want nil", err)
		}
		return f.users.Put(tx, 4, &user{Name: "d"})
	})
	if err != nil {
		t.Fatalf("Update = %v, want the commit", err)
	}
	if v, found, err := getUser(t, f, 4); !found || err != nil || v.Name != "d" {
		t.Errorf("the write beside the failed reads = %+v, %v, %v, want {Name:d} committed", v, found, err)
	}
}

func TestScanReturnsCallbackErrorAsIs(t *testing.T) {
	f := seeded(t)
	appErr := errors.New("app")
	var err error
	view(t, f.db, func(r *bolttable.ReadTx) {
		err = f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) { return true, appErr })
	})
	if err != appErr { //nolint:errorlint // the error must come back with == identity
		t.Errorf("Scan = %v, want fn's error as is", err)
	}
	view(t, f.db, func(r *bolttable.ReadTx) {
		err = f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) { return true, appErr })
	})
	if err != appErr { //nolint:errorlint // the error must come back with == identity
		t.Errorf("Index.Scan = %v, want fn's error as is", err)
	}
	func() {
		defer func() {
			if p := recover(); p != "scan panic" {
				t.Errorf("recovered %v, want the scan function's panic", p)
			}
		}()
		_ = update(t, f.db, func(tx *bolttable.Tx) error {
			if err := f.users.Put(tx, 8, &user{}); err != nil {
				return err
			}
			return f.users.Scan(tx.Read(), bolttable.Range{}, func(uint64, *user) (bool, error) { panic("scan panic") })
		})
	}()
	if _, found, err := getUser(t, f, 8); found || err != nil {
		t.Errorf("the panicking Update's write = %v, %v, want rolled back", found, err)
	}
}

func TestScanStopsWhenContextEnds(t *testing.T) {
	f := newFixture(t)
	noErr(t, update(t, f.db, func(tx *bolttable.Tx) error {
		for k := uint64(1); k <= 600; k++ {
			if err := f.users.Put(tx, k, &user{Tags: []string{"t"}}); err != nil {
				return err
			}
		}
		return nil
	}))
	for _, s := range []struct {
		scan func(r *bolttable.ReadTx, visit func()) error
		name string
	}{
		{name: "Table.Scan", scan: func(r *bolttable.ReadTx, visit func()) error {
			return f.users.Scan(r, bolttable.Range{}, func(uint64, *user) (bool, error) {
				visit()
				return true, nil
			})
		}},
		{name: "Index.Scan", scan: func(r *bolttable.ReadTx, visit func()) error {
			return f.byTag.Scan(r, bolttable.Range{}, func(bolttable.IndexHit[uint64]) (bool, error) {
				visit()
				return true, nil
			})
		}},
	} {
		t.Run(s.name+" cancelled during the scan", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var calls, atCancel int
			err := f.db.View(ctx, func(r *bolttable.ReadTx) error {
				return s.scan(r, func() {
					calls++
					if calls == 10 {
						cancel()
						atCancel = calls
					}
				})
			})
			if !errors.Is(err, context.Canceled) || calls-atCancel > 256 {
				t.Errorf("%s = %v after %d calls (cancelled at %d), want context.Canceled within 256 entries", s.name, err, calls, atCancel)
			}
		})
		t.Run(s.name+" ended before the first entry", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			var calls int
			err := f.db.View(ctx, func(r *bolttable.ReadTx) error {
				cancel()
				return s.scan(r, func() { calls++ })
			})
			if !errors.Is(err, context.Canceled) || calls != 0 {
				t.Errorf("%s = %v after %d calls, want context.Canceled before any entry", s.name, err, calls)
			}
		})
	}
}

func TestReadsRefuseAnotherSchemasDeclarations(t *testing.T) {
	f, other := seeded(t), &fixture{}
	declareFixture(t, other, mustNamespace(t, mustSchema(t, "app"), "app", bolttable.NamespaceOptions{ID: "app"}))
	view(t, f.db, func(r *bolttable.ReadTx) {
		for _, rd := range []read{readGet(1), readScan(), readLookup("a@x"), readIndex(byEmail), readRow(byEmail, "a@x", 1), readTotal()} {
			_, err := rd.call(r, other)
			wantMisuse(t, rd.name+" of another schema's declaration", err)
		}
	})
}

func TestComponentPrefixRange(t *testing.T) {
	type pair struct {
		a, b string
	}
	codec := bolttable.OrderedKey("dev.app.pair",
		func(dst []byte, k pair) []byte { return ordkey.AppendString(ordkey.AppendString(dst, k.a), k.b) },
		func(r *ordkey.Reader) (pair, error) {
			a, err := r.ReadString()
			if err != nil {
				return pair{}, err
			}
			b, err := r.ReadString()
			return pair{a, b}, err
		})
	var tb *bolttable.Table[pair, user]
	db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
		tb = bolttable.Must(bolttable.DefineTable(ns, "pairs", codec, bolttable.JSON[user](), bolttable.TableOptions{ID: "app.pairs"}))
	})
	for _, k := range []pair{{"a", "1"}, {"a", "2"}, {"ab", "1"}, {"b", "1"}} {
		mustPutIn(t, db, tb, k, user{})
	}
	var got []string
	view(t, db, func(r *bolttable.ReadTx) {
		if err := tb.Scan(r, bolttable.Range{Prefix: ordkey.AppendString(nil, "a")}, func(k pair, _ *user) (bool, error) {
			got = append(got, k.a+"/"+k.b)
			return true, nil
		}); err != nil {
			t.Error(err)
		}
	})
	if strings.Join(got, ",") != "a/1,a/2" {
		t.Errorf("a component prefix scan = %v, want [a/1 a/2]", got)
	}
}
