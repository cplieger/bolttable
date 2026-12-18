package bolttable_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// headerLookalike is an app codec of Blob whose encoding starts with a
// header that parses: the header variants must still refuse it.
type headerLookalike struct{}

func (headerLookalike) Format() string   { return "test.lookalike" }
func (headerLookalike) Revision() string { return "a" }
func (headerLookalike) Append(dst []byte, v *bolttable.Blob) ([]byte, error) {
	h := bolttable.BlobHeader{Base: v.Base, Size: uint64(len(v.Data)), SHA256: sha256.Sum256(v.Data)}
	return append(append(dst, bolttable.EncodeBlobHeader(h)...), v.Data...), nil
}

func (headerLookalike) Decode(b []byte, v *bolttable.Blob) error {
	v.Data = b[min(len(b), bolttable.BlobHeaderSize):]
	return nil
}

func (headerLookalike) Schema() bolttable.Descriptor {
	d, _ := bolttable.OpaqueDescriptor("test.lookalike")
	return d
}

func TestHeaderVariantNeedsBlobsCodec(t *testing.T) {
	for _, c := range []struct {
		codec bolttable.Codec[bolttable.Blob]
		name  string
	}{
		{bolttable.JSON[bolttable.Blob](bolttable.JSONOptions{}), "JSON"},
		{headerLookalike{}, "an app codec whose bytes parse as a header"},
	} {
		t.Run(c.name, func(t *testing.T) {
			lookalike := func(t *testing.T, ns *bolttable.Namespace) *bolttable.Table[[]byte, bolttable.Blob] {
				tb, err := bolttable.DefineTable(ns, 'j', "lookalike", bolttable.BytesKey{}, c.codec, bolttable.TableOptions{ID: "app.lookalike"})
				if err != nil {
					t.Fatal(err)
				}
				return tb
			}
			fresh := func(t *testing.T) *bolttable.Table[[]byte, bolttable.Blob] {
				return lookalike(t, mustNamespace(t, mustSchema(t, "app"), "app", bolttable.NamespaceOptions{ID: "app"}))
			}
			_, err := bolttable.DefineIndexOnHeader(fresh(t), "by_size", bolttable.IndexOptions{Revision: "a"}, sizeEntries)
			wantMisuse(t, "DefineIndexOnHeader", err)
			_, err = bolttable.DefineCounterOnHeader(fresh(t), "bytes", bolttable.CounterOptions{Revision: "a"}, func([]byte, bolttable.BlobHeader) (int64, error) { return 1, nil })
			wantMisuse(t, "DefineCounterOnHeader", err)
			var tb *bolttable.Table[[]byte, bolttable.Blob]
			db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) { tb = lookalike(t, ns) })
			k := []byte("k")
			if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, k, &bolttable.Blob{Base: blobBase, Data: []byte("p")}) }); err != nil {
				t.Fatal(err)
			}
			view(t, db, func(r *bolttable.ReadTx) {
				_, _, err := bolttable.GetBlobHeader(tb, r, k)
				wantMisuse(t, "GetBlobHeader", err)
				err = bolttable.ScanBlobHeaders(tb, r, bolttable.Range{}, func([]byte, bolttable.BlobHeader) (bool, error) { return true, nil })
				wantMisuse(t, "ScanBlobHeaders", err)
			})
			header := bolttable.EncodeBlobHeader(bolttable.BlobHeader{Base: blobBase, Size: 1})
			_, _, err = bolttable.DecodeRemovedBlob(tb, bolttable.Removed{Table: "app.lookalike", Key: k, Old: header, Header: true})
			wantMisuse(t, "DecodeRemovedBlob", err)
		})
	}
}

// allocated answers the heap bytes fn allocates.
func allocated(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// countPayloadReads counts the library's reads of a payload until the
// test ends.
func countPayloadReads(t *testing.T) *int {
	t.Helper()
	n := new(int)
	t.Cleanup(bolttable.SetPayloadReadHook(func(string, int) { *n++ }))
	return n
}

func TestGetBlobHeaderReadsNoPayload(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 64<<20)
	data := payload(20, 32<<20)
	k := blobKey(1, "a")
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: data})
	want := bolttable.BlobHeader{Base: blobBase, Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	reads := countPayloadReads(t)
	var h bolttable.BlobHeader
	var found bool
	var err error
	heap := allocated(func() { h, found, err = f.header(t, k) })
	if err != nil || !found || h != want {
		t.Fatalf("GetBlobHeader = %+v, %v, %v, want %+v", h, found, err, want)
	}
	if *reads != 0 || heap > 1<<20 {
		t.Errorf("GetBlobHeader read the payload %d times and allocated %d bytes, want none and under 1 MiB", *reads, heap)
	}
	if _, _, err := f.get(t, k); err != nil || *reads == 0 {
		t.Errorf("Get = %v with %d payload reads; the seam must see Get's copy", err, *reads)
	}
	if _, found, err := f.header(t, blobKey(1, "absent")); found || err != nil {
		t.Errorf("GetBlobHeader of an absent key = %v, %v, want false, nil", found, err)
	}
	t.Run("damage", func(t *testing.T) {
		valid := f.stored(t, k)
		for _, c := range []struct {
			name  string
			value []byte
			what  bolttable.CorruptWhat
		}{
			{"a framing number of 2", append([]byte{2}, valid[1:]...), bolttable.CorruptRowValue},
			{"a payload one byte short", valid[:len(valid)-1], bolttable.CorruptPayload},
		} {
			bad := blobKey(2, c.name)
			plantRow(t, f.db, f.blobs, bad, c.value)
			_, _, err := f.header(t, bad)
			wantCorruptIn(t, c.name, err, "blobs", c.what, "", fingerprintIn(t, f.db, bad))
		}
		flipped := slices.Clone(valid)
		flipped[len(flipped)-1] ^= 0xFF
		plantRow(t, f.db, f.blobs, blobKey(2, "flipped"), flipped)
		if got, found, err := f.header(t, blobKey(2, "flipped")); err != nil || !found || got != want {
			t.Errorf("GetBlobHeader of a flipped payload = %+v, %v, %v, want the stored header", got, found, err)
		}
	})
	t.Run("every read", func(t *testing.T) {
		if err := update(t, f.db, func(tx *bolttable.Tx) error {
			got, found, err := bolttable.GetBlobHeader(f.blobs, tx.Read(), k)
			if err != nil || !found || got != want {
				t.Errorf("GetBlobHeader in a write transaction = %+v, %v, %v", got, found, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		closeDB(t, f.db)
		s := mustSchema(t, "app")
		read := &blobFixture{}
		declareBlobs(t, read, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}), 64<<20)
		rdb, err := bolttable.OpenReadOnly(t.Context(), f.path, s, bolttable.ReadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rdb.Close(closeContext(t)) })
		if err := rdb.View(t.Context(), func(r *bolttable.ReadTx) error {
			got, found, err := bolttable.GetBlobHeader(read.blobs, r, k)
			if err != nil || !found || got != want {
				t.Errorf("GetBlobHeader in a ReadDB = %+v, %v, %v", got, found, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestScanBlobHeadersBothDirections(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	keys := [][]byte{blobKey(1, "a"), blobKey(1, "b"), blobKey(1, "c"), blobKey(2, "a")}
	for i, k := range keys {
		f.put(t, k, bolttable.Blob{Base: blobBase, Data: make([]byte, i+1)})
	}
	walk := func(rg bolttable.Range) (got [][]byte) {
		view(t, f.db, func(r *bolttable.ReadTx) {
			if err := bolttable.ScanBlobHeaders(f.blobs, r, rg, func(k []byte, h bolttable.BlobHeader) (bool, error) {
				i := slices.IndexFunc(keys, func(x []byte) bool { return string(x) == string(k) })
				if i < 0 || h.Size != uint64(i+1) || h.SHA256 != sha256.Sum256(make([]byte, i+1)) || !h.Base.Equal(blobBase) {
					t.Errorf("key %x has header %+v, want its stored one", k, h)
				}
				got = append(got, k)
				return true, nil
			}); err != nil {
				t.Errorf("ScanBlobHeaders(%+v) = %v", rg, err)
			}
		})
		return got
	}
	reversed := slices.Clone(keys)
	slices.Reverse(reversed)
	for _, c := range []struct {
		name string
		rg   bolttable.Range
		want [][]byte
	}{
		{"ascending", bolttable.Range{}, keys},
		{"Reverse", bolttable.Range{Reverse: true}, reversed},
		{"a Prefix", bolttable.Range{Prefix: u64(1)}, keys[:3]},
	} {
		if got := walk(c.rg); !slices.EqualFunc(got, c.want, func(a, b []byte) bool { return string(a) == string(b) }) {
			t.Errorf("%s visits %x, want %x", c.name, got, c.want)
		}
	}
	stop := errors.New("stop")
	view(t, f.db, func(r *bolttable.ReadTx) {
		if err := bolttable.ScanBlobHeaders(f.blobs, r, bolttable.Range{}, func([]byte, bolttable.BlobHeader) (bool, error) { return false, stop }); err != stop { //nolint:errorlint // fn's error is returned as is
			t.Errorf("ScanBlobHeaders = %v, want fn's error as is", err)
		}
	})
	if err := update(t, f.db, func(tx *bolttable.Tx) error {
		for i := range 600 {
			if err := f.blobs.Put(tx, blobKey(3, string(binary.BigEndian.AppendUint16(nil, uint16(i)))), &bolttable.Blob{Base: blobBase}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	visited := 0
	err := f.db.View(ctx, func(r *bolttable.ReadTx) error {
		return bolttable.ScanBlobHeaders(f.blobs, r, bolttable.Range{Prefix: u64(3)}, func([]byte, bolttable.BlobHeader) (bool, error) {
			visited++
			if visited == 10 {
				cancel()
			}
			return true, nil
		})
	})
	if !errors.Is(err, context.Canceled) || visited > 10+256 {
		t.Errorf("a cancelled walk = %v after %d rows, want the context's error within 256 rows", err, visited)
	}
}

func TestHeaderOnlyDeleteCopiesNoPayload(t *testing.T) {
	const size = 32 << 20
	for _, c := range []struct {
		name  string
		write func(t *testing.T, f *blobFixture, tx *bolttable.Tx) error
	}{
		{"a direct Delete", func(_ *testing.T, f *blobFixture, tx *bolttable.Tx) error {
			_, err := f.blobs.Delete(tx, blobKey(1, "a"))
			return err
		}},
		{"an OwnerKey cascade delete", func(_ *testing.T, f *blobFixture, tx *bolttable.Tx) error {
			_, err := f.owners.Delete(tx, 1)
			return err
		}},
		{"a Put over a stored blob", func(_ *testing.T, f *blobFixture, tx *bolttable.Tx) error {
			return f.blobs.Put(tx, blobKey(1, "a"), &bolttable.Blob{Base: blobBase, Data: []byte("small")})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newBlobFixture(t, storeOptions(), 64<<20)
			f.putOwner(t, 1)
			f.put(t, blobKey(1, "a"), bolttable.Blob{Base: blobBase, Data: payload(21, size)})
			f.put(t, blobKey(1, "b"), bolttable.Blob{Base: blobBase, Data: []byte("kept")})
			reads := countPayloadReads(t)
			var err error
			heap := allocated(func() { err = update(t, f.db, func(tx *bolttable.Tx) error { return c.write(t, f, tx) }) })
			if err != nil {
				t.Fatal(err)
			}
			if *reads != 0 || heap > 4<<20 {
				t.Errorf("the write read the payload %d times and allocated %d bytes, want none and no payload-sized buffer", *reads, heap)
			}
			wantClean(t, f.db)
		})
	}
}

func TestBlobsSealRefusesValueReaders(t *testing.T) {
	for _, c := range []struct {
		declare func(t *testing.T, owners *bolttable.Table[uint64, row], blobs *bolttable.Table[[]byte, bolttable.Blob]) error
		name    string
		names   string // the declaration the refusal names
	}{
		{func(_ *testing.T, _ *bolttable.Table[uint64, row], blobs *bolttable.Table[[]byte, bolttable.Blob]) error {
			_, err := bolttable.DefineIndex(blobs, "by_data", bolttable.IndexOptions{Revision: "a"}, func(_ []byte, v *bolttable.Blob) ([]bolttable.Entry, error) {
				return []bolttable.Entry{{Key: v.Data}}, nil
			})
			return err
		}, "a plain DefineIndex", "by_data"},
		{func(_ *testing.T, _ *bolttable.Table[uint64, row], blobs *bolttable.Table[[]byte, bolttable.Blob]) error {
			_, err := bolttable.DefineCounter(blobs, "data_bytes", bolttable.CounterOptions{Revision: "a"}, func(_ []byte, v *bolttable.Blob) (int64, error) { return int64(len(v.Data)), nil })
			return err
		}, "a DefineCounter", "data_bytes"},
		{func(_ *testing.T, owners *bolttable.Table[uint64, row], blobs *bolttable.Table[[]byte, bolttable.Blob]) error {
			_, err := bolttable.DefineCascadePrefix(owners, blobs, "by_row", u64, bolttable.CascadeOptions[uint64, []byte, bolttable.Blob]{
				Revision: "a",
				Owner:    func(k []byte, _ *bolttable.Blob) (uint64, bool, error) { return ownerOfBlob(k) },
			})
			return err
		}, "an Owner cascade", "by_row"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := mustSchema(t, "app")
			ns := mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"})
			owners := mustTable(t, ns, 'o', "owners", bolttable.TableOptions{ID: "app.owners"})
			blobs, err := bolttable.DefineTable(ns, 'b', "blobs", bolttable.BytesKey{}, blobCodec(t), bolttable.TableOptions{ID: "app.blobs"})
			if err != nil {
				t.Fatal(err)
			}
			if err := c.declare(t, owners, blobs); err != nil {
				t.Fatalf("the declaration itself = %v; the seal refuses it", err)
			}
			_, err = bolttable.Create(t.Context(), t.TempDir()+"/x.db", s, storeOptions(), nil)
			if !errors.Is(err, bolttable.ErrMisuse) || !strings.Contains(err.Error(), c.names) {
				t.Errorf("Create = %v, want ErrMisuse naming %q", err, c.names)
			}
		})
	}
	t.Run("an OwnerKey cascade and the header variants", func(t *testing.T) {
		newBlobFixture(t, storeOptions(), 0)
	})
}

func TestHeaderOnlyDeleteOverBadPayload(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	f.putOwner(t, 1)
	f.putOwner(t, 2)
	damage := func(t *testing.T, k []byte, change func(v []byte) []byte) {
		t.Helper()
		f.put(t, k, bolttable.Blob{Base: blobBase, Data: payload(30, 500)})
		plantRow(t, f.db, f.blobs, k, change(slices.Clone(f.stored(t, k))))
	}
	truncate := func(v []byte) []byte { return v[:len(v)-1] }
	flip := func(v []byte) []byte { v[len(v)-1] ^= 0xFF; return v }
	write := func(t *testing.T, what string, fn func(tx *bolttable.Tx) error) {
		t.Helper()
		if err := update(t, f.db, fn); err != nil {
			t.Errorf("%s = %v", what, err)
		}
		wantClean(t, f.db)
	}
	for _, c := range []struct {
		change func(v []byte) []byte
		name   string
	}{{truncate, "a truncated payload"}, {flip, "a flipped payload byte"}} {
		t.Run(c.name, func(t *testing.T) {
			k := blobKey(1, c.name)
			damage(t, k, c.change)
			write(t, "Delete", func(tx *bolttable.Tx) error {
				deleted, err := f.blobs.Delete(tx, k)
				if !deleted {
					t.Error("Delete answered not deleted")
				}
				return err
			})
			damage(t, k, c.change)
			write(t, "Put", func(tx *bolttable.Tx) error {
				return f.blobs.Put(tx, k, &bolttable.Blob{Base: blobBase, Data: []byte("again")})
			})
			if got, _, err := f.get(t, k); err != nil || string(got.Data) != "again" {
				t.Errorf("Get after the Put = %q, %v", got.Data, err)
			}
		})
	}
	t.Run("a flipped payload under its owner's cascade", func(t *testing.T) {
		k := blobKey(2, "flipped")
		damage(t, k, flip)
		write(t, "the owner's Delete", func(tx *bolttable.Tx) error { _, err := f.owners.Delete(tx, 2); return err })
		if _, ok := storedRow(t, f.db, f.blobs, k); ok {
			t.Error("the flipped blob outlived its owner")
		}
	})
}

func TestHeaderOnlyRemovedCarriesHeader(t *testing.T) {
	var removed []bolttable.Removed
	o := storeOptions()
	o.BeforeCommit = func(_ *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		removed = append(removed, p.Removed...)
		return p.Touched, nil
	}
	f := newBlobFixture(t, o, 0)
	f.putOwner(t, 1)
	k := blobKey(1, "a")
	data := []byte("the payload")
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: data})
	header := f.stored(t, k)[:bolttable.BlobHeaderSize]
	if err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.owners.Delete(tx, 1); return err }); err != nil {
		t.Fatal(err)
	}
	if len(removed) != 1 {
		t.Fatalf("BeforeCommit saw %d removed rows, want 1", len(removed))
	}
	r := removed[0]
	if r.Table != "app.blobs" || string(r.Key) != string(k) || string(r.Old) != string(header) || !r.Header || r.Cause != bolttable.RemovedByCascade {
		t.Errorf("Removed = %+v, want the key and the 49 header bytes with Header set", r)
	}
	gotKey, h, err := bolttable.DecodeRemovedBlob(f.blobs, r)
	if err != nil || string(gotKey) != string(k) || h.Size != uint64(len(data)) || h.SHA256 != sha256.Sum256(data) || !h.Base.Equal(blobBase) {
		t.Errorf("DecodeRemovedBlob = %x, %+v, %v", gotKey, h, err)
	}
	_, _, err = f.blobs.DecodeRemoved(r)
	wantMisuse(t, "DecodeRemoved of a header-only Removed", err)
	plain := r
	plain.Header = false
	_, _, err = bolttable.DecodeRemovedBlob(f.blobs, plain)
	wantMisuse(t, "DecodeRemovedBlob without Header", err)
	other := r
	other.Table = "app.owners"
	_, _, err = bolttable.DecodeRemovedBlob(f.blobs, other)
	wantMisuse(t, "DecodeRemovedBlob of another table's row", err)
}

// idBlobs declares, in ns, the Blobs table app.ids keyed by Uint64Key with
// the header counter bytes and the header index by_size.
func idBlobs(t *testing.T, ns *bolttable.Namespace) (*bolttable.Table[uint64, bolttable.Blob], *bolttable.Counter[uint64, bolttable.Blob]) {
	t.Helper()
	tb, err := bolttable.DefineTable(ns, 'i', "ids", bolttable.Uint64Key{}, blobCodec(t), bolttable.TableOptions{ID: "app.ids", MaxValue: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	c, err := bolttable.DefineCounterOnHeader(tb, "bytes", bolttable.CounterOptions{Revision: "a"}, func(_ uint64, h bolttable.BlobHeader) (int64, error) { return int64(h.Size), nil })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bolttable.DefineIndexOnHeader(tb, "by_size", bolttable.IndexOptions{Revision: "a"}, func(_ uint64, h bolttable.BlobHeader) ([]bolttable.Entry, error) {
		return sizeEntries(nil, h)
	}); err != nil {
		t.Fatal(err)
	}
	return tb, c
}

func TestHeaderRecountsCopyNoPayload(t *testing.T) {
	const size = 32 << 20
	var tb *bolttable.Table[uint64, bolttable.Blob]
	var bytesCounter *bolttable.Counter[uint64, bolttable.Blob]
	define := func(ns *bolttable.Namespace) { tb, bytesCounter = idBlobs(t, ns) }
	db, path := createWith(t, storeOptions(), define)
	if err := update(t, db, func(tx *bolttable.Tx) error {
		if err := tb.Put(tx, 1, &bolttable.Blob{Base: blobBase, Data: payload(40, size)}); err != nil {
			return err
		}
		for k := range uint64(400) { // rows between the blob and the planted row keep them in separate leaves
			if err := tb.Put(tx, 2+k, &bolttable.Blob{Base: blobBase}); err != nil {
				return err
			}
		}
		return bolttable.SetDriftFlag(tx, bytesCounter)
	}); err != nil {
		t.Fatal(err)
	}
	t.Run("a drifted counter's Total", func(t *testing.T) {
		var total int64
		var err error
		heap := allocated(func() { view(t, db, func(r *bolttable.ReadTx) { total, err = bytesCounter.Total(r) }) })
		if err != nil || total != size || heap > 1<<20 {
			t.Errorf("Total = %d, %v, allocating %d bytes; want %d with no payload-sized buffer", total, err, heap, size)
		}
	})
	t.Run("DeleteUnparsableRows' rebuild", func(t *testing.T) {
		plantRow(t, db, tb, []byte("bad"), bolttable.EncodeBlobHeader(bolttable.BlobHeader{Base: blobBase, SHA256: sha256.Sum256(nil)}))
		closeDB(t, db)
		s := mustSchema(t, "app")
		define(mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}))
		o := lockedOptions(t, path)
		var n int
		var err error
		heap := allocated(func() { n, err = bolttable.DeleteUnparsableRows(t.Context(), path, s, o, "app.ids") })
		// The open's page check reads the payload's overflow span once; the rebuild copies none.
		if err != nil || n != 1 || heap > size+4<<20 {
			t.Errorf("DeleteUnparsableRows = %d, %v, allocating %d bytes; want 1 with one payload-sized buffer, the open's page check", n, err, heap)
		}
	})
}
