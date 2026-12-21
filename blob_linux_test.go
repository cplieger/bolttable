package bolttable_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/cplieger/bolttable/v2"
)

// blobFixture is a store with table app.owners keyed by Uint64Key and
// the Blobs table app.blobs keyed by an owner's key then a part name,
// cascaded from app.owners with OwnerKey, with the header index by_size
// (key the payload's size) and the header counter bytes (each row's
// size).
type blobFixture struct {
	db     *bolttable.DB
	owners *bolttable.Table[uint64, row]
	blobs  *bolttable.Table[[]byte, bolttable.Blob]
	bySize *bolttable.Index[[]byte, bolttable.Blob]
	bytes  *bolttable.Counter[[]byte, bolttable.Blob]
	path   string
}

var blobBase = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

func blobCodec(t testing.TB) bolttable.Codec[bolttable.Blob] {
	t.Helper()
	c, err := bolttable.Blobs(bolttable.BlobOptions{Layout: "test.payload"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func blobKey(owner uint64, part string) []byte { return append(u64(owner), part...) }

func ownerOfBlob(k []byte) (uint64, bool, error) {
	if len(k) < 8 {
		return 0, false, nil
	}
	return binary.BigEndian.Uint64(k), true, nil
}

func sizeEntries(_ []byte, h bolttable.BlobHeader) ([]bolttable.Entry, error) {
	return []bolttable.Entry{{Key: binary.BigEndian.AppendUint64(nil, h.Size)}}, nil
}

// declareBlobs declares the fixture's tables in ns, app.blobs under
// maxValue, setting f's fields.
func declareBlobs(t *testing.T, f *blobFixture, ns *bolttable.Namespace, maxValue int) {
	t.Helper()
	var err error
	if f.owners, err = bolttable.DefineTable(ns, 'o', "owners", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.owners"}); err != nil {
		t.Fatal(err)
	}
	if f.blobs, err = bolttable.DefineTable(ns, 'b', "blobs", bolttable.BytesKey{}, blobCodec(t), bolttable.TableOptions{ID: "app.blobs", MaxValue: maxValue}); err != nil {
		t.Fatal(err)
	}
	if f.bySize, err = bolttable.DefineIndexOnHeader(f.blobs, "by_size", bolttable.IndexOptions{Revision: "a"}, sizeEntries); err != nil {
		t.Fatal(err)
	}
	if f.bytes, err = bolttable.DefineCounterOnHeader(f.blobs, "bytes", bolttable.CounterOptions{Revision: "a"}, func(_ []byte, h bolttable.BlobHeader) (int64, error) {
		return int64(h.Size), nil
	}); err != nil {
		t.Fatal(err)
	}
	_, err = bolttable.DefineCascadePrefix(f.owners, f.blobs, "blobs", u64, bolttable.CascadeOptions[uint64, []byte, bolttable.Blob]{Revision: "a", OwnerKey: ownerOfBlob})
	mustCascade(t, err)
}

func newBlobFixture(t *testing.T, o bolttable.Options, maxValue int) *blobFixture {
	t.Helper()
	f := &blobFixture{}
	f.db, f.path = createWith(t, o, func(ns *bolttable.Namespace) { declareBlobs(t, f, ns, maxValue) })
	return f
}

// payload answers n bytes derived from seed.
func payload(seed uint64, n int) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8), byte(seed >> 16)})
	_, _ = r.Read(b)
	return b
}

func (f *blobFixture) put(t *testing.T, k []byte, b bolttable.Blob) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return f.blobs.Put(tx, k, &b) }); err != nil {
		t.Fatalf("Put %x: %v", k, err)
	}
}

func (f *blobFixture) putOwner(t *testing.T, k uint64) {
	t.Helper()
	if err := update(t, f.db, func(tx *bolttable.Tx) error { return f.owners.Put(tx, k, &row{N: int(k)}) }); err != nil {
		t.Fatalf("Put owner %d: %v", k, err)
	}
}

func (f *blobFixture) get(t *testing.T, k []byte) (bolttable.Blob, bool, error) {
	t.Helper()
	var b bolttable.Blob
	var found bool
	var err error
	view(t, f.db, func(r *bolttable.ReadTx) { b, found, err = f.blobs.Get(r, k) })
	return b, found, err
}

func (f *blobFixture) header(t *testing.T, k []byte) (bolttable.BlobHeader, bool, error) {
	t.Helper()
	var h bolttable.BlobHeader
	var found bool
	var err error
	view(t, f.db, func(r *bolttable.ReadTx) { h, found, err = bolttable.GetBlobHeader(f.blobs, r, k) })
	return h, found, err
}

// rowBySize answers Index.Row of k's by_size entry, the key size.
func (f *blobFixture) rowBySize(t *testing.T, k []byte, size int) (bolttable.Blob, bool, error) {
	t.Helper()
	var b bolttable.Blob
	var found bool
	var err error
	view(t, f.db, func(r *bolttable.ReadTx) {
		err = f.bySize.Scan(r, bolttable.Exact(binary.BigEndian.AppendUint64(nil, uint64(size))), func(hit bolttable.IndexHit[[]byte]) (bool, error) {
			if !bytes.Equal(hit.RowKey, k) {
				return true, nil
			}
			b, found, err = f.bySize.Row(r, hit)
			return false, err
		})
	})
	return b, found, err
}

// stored answers the bytes stored at k in app.blobs.
func (f *blobFixture) stored(t *testing.T, k []byte) []byte {
	t.Helper()
	v, ok := storedRow(t, f.db, f.blobs, k)
	if !ok {
		t.Fatalf("no row stored at %x", k)
	}
	return v
}

func wantBlob(t *testing.T, what string, got bolttable.Blob, base time.Time, data []byte) {
	t.Helper()
	if !got.Base.Equal(base) || got.Base.Location() != time.UTC {
		t.Errorf("%s: Base = %v, want %v in UTC", what, got.Base, base)
	}
	if got.Data == nil || !bytes.Equal(got.Data, data) {
		t.Errorf("%s: Data of %d bytes (nil %v), want the %d stored", what, len(got.Data), got.Data == nil, len(data))
	}
}

func TestBlobRoundTrip(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	big := payload(1, 1<<20)
	zone := time.FixedZone("plus-two", 2*3600)
	earliest, latest := time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64-int64(time.Hour))
	cases := []struct {
		name string
		base time.Time
		data []byte
	}{
		{"a blob of 1 MiB", blobBase, big},
		{"an empty blob", blobBase, nil},
		{"a non-UTC Base", blobBase.In(zone), []byte("x")},
		{"the earliest Base", earliest, []byte("e")},
		{"the latest Base", latest, []byte("l")},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			k := blobKey(1, string(rune('a'+i)))
			f.put(t, k, bolttable.Blob{Base: c.base, Data: c.data})
			got, found, err := f.get(t, k)
			if err != nil || !found {
				t.Fatalf("Get = %v, %v", found, err)
			}
			wantBlob(t, "Get", got, c.base, c.data)
			if len(got.Data) != len(c.data) {
				t.Errorf("Data has %d bytes, want %d", len(got.Data), len(c.data))
			}
			row, found, err := f.rowBySize(t, k, len(c.data))
			if err != nil || !found {
				t.Fatalf("by_size's Row = %v, %v", found, err)
			}
			wantBlob(t, "by_size's Row", row, c.base, c.data)
		})
	}
	for _, c := range []struct {
		name string
		base time.Time
	}{
		{"the zero Base", time.Time{}},
		{"a Base past 2262", time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"a Base past SetOp's latest", latest.Add(time.Nanosecond)},
	} {
		t.Run(c.name, func(t *testing.T) {
			k := blobKey(2, c.name)
			var first, second error
			err := update(t, f.db, func(tx *bolttable.Tx) error {
				if err := f.owners.Put(tx, 9, &row{N: 9}); err != nil {
					return err
				}
				first = f.blobs.Put(tx, k, &bolttable.Blob{Base: c.base, Data: []byte("p")})
				second = f.owners.Put(tx, 10, &row{N: 10})
				return nil
			})
			if !errors.Is(first, bolttable.ErrMisuse) {
				t.Errorf("Put = %v, want an error wrapping ErrMisuse", first)
			}
			if !errors.Is(second, bolttable.ErrMisuse) || !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("the next Put = %v and Update = %v, want the poisoned transaction's fault", second, err)
			}
			if _, ok := storedRow(t, f.db, f.owners, u64(9)); ok {
				t.Error("the poisoned transaction committed its earlier Put")
			}
		})
	}
}

func TestBlobHeaderComputedByPut(t *testing.T) {
	var removed []bolttable.Removed
	o := storeOptions()
	o.BeforeCommit = func(_ *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		removed = append(removed, p.Removed...)
		return p.Touched, nil
	}
	f := newBlobFixture(t, o, 0)
	data := payload(2, 70_000)
	k := blobKey(1, "a")
	f.putOwner(t, 1)
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: data})
	fixed := blobKey(3, "golden")
	f.put(t, fixed, bolttable.Blob{Base: time.Unix(1_700_000_000, 123_456_789), Data: []byte("bolttable blob")})
	wantGoldenHex(t, filepath.Join("testdata", "blob-row.golden"), f.stored(t, fixed))
	if err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.owners.Delete(tx, 1); return err }); err != nil {
		t.Fatal(err)
	}
	if len(removed) != 1 {
		t.Fatalf("BeforeCommit saw %d removed rows, want 1", len(removed))
	}
	gotKey, h, err := bolttable.DecodeRemovedBlob(f.blobs, removed[0])
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotKey, k) || h.Size != uint64(len(data)) || h.SHA256 != sha256.Sum256(data) || !h.Base.Equal(blobBase) {
		t.Errorf("DecodeRemovedBlob = %x, %+v; want %x, size %d and the payload's SHA-256 at %v", gotKey, h, k, len(data), blobBase)
	}
}

// wantGoldenHex compares got with the hex golden file at path, which
// UPDATE_GOLDEN=1 rewrites.
func wantGoldenHex(t *testing.T, path string, got []byte) {
	t.Helper()
	text := hex.EncodeToString(got) + "\n"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (regenerate with UPDATE_GOLDEN=1 go test -run %s .)", err, t.Name())
	}
	if string(want) != text {
		t.Errorf("stored bytes %s differ from %s %s (regenerate with UPDATE_GOLDEN=1 go test -run %s .)", text, path, want, t.Name())
	}
}

func TestBlobGetReturnsFreshCopy(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	data := payload(3, 64<<10)
	k := blobKey(1, "a")
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: data})
	first, _, err := f.get(t, k)
	if err != nil {
		t.Fatal(err)
	}
	first.Data[0] ^= 0xFF
	kept, _, err := f.get(t, k)
	if err != nil {
		t.Fatal(err)
	}
	wantBlob(t, "Get after changing an earlier answer", kept, blobBase, data)
	before := fileSize(t, f.path)
	for i := range 16 {
		f.put(t, blobKey(2, string(rune('a'+i))), bolttable.Blob{Base: blobBase, Data: payload(uint64(10+i), 1<<20)})
	}
	if after := fileSize(t, f.path); after < before+(8<<20) {
		t.Fatalf("the file grew from %d to %d bytes, want past its mapping", before, after)
	}
	wantBlob(t, "an answer after the file grew", kept, blobBase, data)
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

func TestBlobFramingErrors(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	data := payload(4, 100)
	good := blobKey(1, "good")
	f.put(t, good, bolttable.Blob{Base: blobBase, Data: data})
	valid := f.stored(t, good)
	for _, c := range []struct {
		name  string
		value []byte
		what  bolttable.CorruptWhat
	}{
		{"a framing number of 2", append([]byte{2}, valid[1:]...), bolttable.CorruptRowValue},
		{"a 48-byte value", valid[:48], bolttable.CorruptRowValue},
		{"a payload one byte short", valid[:len(valid)-1], bolttable.CorruptPayload},
		{"a payload one byte long", append(slices.Clone(valid), 0), bolttable.CorruptPayload},
	} {
		t.Run(c.name, func(t *testing.T) {
			k := blobKey(2, c.name)
			plantRow(t, f.db, f.blobs, k, c.value)
			fp := fingerprintIn(t, f.db, k)
			_, _, getErr := f.get(t, k)
			_, _, headerErr := f.header(t, k)
			var scanErr, scanHeadersErr error
			view(t, f.db, func(r *bolttable.ReadTx) {
				scanErr = f.blobs.Scan(r, bolttable.Exact(k), func([]byte, *bolttable.Blob) (bool, error) { return true, nil })
				scanHeadersErr = bolttable.ScanBlobHeaders(f.blobs, r, bolttable.Exact(k), func([]byte, bolttable.BlobHeader) (bool, error) { return true, nil })
			})
			for what, err := range map[string]error{"Get": getErr, "GetBlobHeader": headerErr, "Scan": scanErr, "ScanBlobHeaders": scanHeadersErr} {
				wantCorruptIn(t, what, err, "blobs", c.what, "", fp)
				if errors.Is(err, bolttable.ErrNotFound) {
					t.Errorf("%s = %v matches ErrNotFound", what, err)
				}
			}
		})
	}
}

func TestBlobIndexRowChecksTheLength(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	data := payload(4, 100)
	k := blobKey(1, "a")
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: data})
	valid := f.stored(t, k)
	for _, c := range []struct {
		name  string
		value []byte
	}{
		{"a payload one byte short", valid[:len(valid)-1]},
		{"a payload one byte long", append(slices.Clone(valid), 0)},
	} {
		t.Run(c.name, func(t *testing.T) {
			plantRow(t, f.db, f.blobs, k, c.value) // by_size's entry for k stays
			_, _, err := f.rowBySize(t, k, len(data))
			wantCorruptIn(t, "Index.Row", err, "blobs", bolttable.CorruptPayload, "", fingerprintIn(t, f.db, k))
		})
	}
}

func TestMaxValueCountsTheHeader(t *testing.T) {
	t.Run("a MaxValue of 1000", func(t *testing.T) {
		f := newBlobFixture(t, storeOptions(), 1000)
		f.put(t, blobKey(1, "a"), bolttable.Blob{Base: blobBase, Data: make([]byte, 1000-bolttable.BlobHeaderSize)})
		wantTooLarge(t, f, 1000-bolttable.BlobHeaderSize+1)
	})
	t.Run("no MaxValue", func(t *testing.T) {
		f := newBlobFixture(t, storeOptions(), 0)
		f.put(t, blobKey(1, "a"), bolttable.Blob{Base: blobBase, Data: make([]byte, 16<<20-bolttable.BlobHeaderSize)})
		wantTooLarge(t, f, 16<<20-bolttable.BlobHeaderSize+1)
	})
	t.Run("a JSON table", func(t *testing.T) {
		var tb *bolttable.Table[uint64, row]
		db, _ := createWith(t, storeOptions(), func(ns *bolttable.Namespace) {
			var err error
			if tb, err = bolttable.DefineTable(ns, 't', "t", bolttable.Uint64Key{}, rowCodec(), bolttable.TableOptions{ID: "app.t", MaxValue: 7}); err != nil {
				t.Fatal(err)
			}
		})
		if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 1, &row{N: 1}) }); err != nil {
			t.Errorf(`Put of {"n":1}, 7 bytes = %v`, err)
		}
		if err := update(t, db, func(tx *bolttable.Tx) error { return tb.Put(tx, 2, &row{N: 12}) }); !errors.Is(err, bolttable.ErrTooLarge) {
			t.Errorf(`Put of {"n":12}, 8 bytes = %v, want ErrTooLarge`, err)
		}
	})
	t.Run("a MaxValue out of range", func(t *testing.T) {
		for _, m := range []int{-1, math.MaxInt32} {
			ns := mustNamespace(t, mustSchema(t, "app"), "app", bolttable.NamespaceOptions{ID: "app"})
			if _, err := bolttable.DefineTable(ns, 'b', "blobs", bolttable.BytesKey{}, blobCodec(t), bolttable.TableOptions{ID: "app.blobs", MaxValue: m}); !errors.Is(err, bolttable.ErrMisuse) {
				t.Errorf("DefineTable with MaxValue %d = %v, want ErrMisuse", m, err)
			}
		}
	})
	t.Run("a later build lowers MaxValue", func(t *testing.T) {
		f := newBlobFixture(t, storeOptions(), 2000)
		k := blobKey(1, "a")
		data := payload(5, 1500)
		f.put(t, k, bolttable.Blob{Base: blobBase, Data: data})
		closeDB(t, f.db)
		lower := &blobFixture{}
		s := mustSchema(t, "app")
		declareBlobs(t, lower, mustNamespace(t, s, "app", bolttable.NamespaceOptions{ID: "app"}), 1000)
		db, err := bolttable.Open(t.Context(), f.path, s, storeOptions())
		closeAtEnd(t, wantStore(t, db, err))
		lower.db = db
		got, found, err := lower.get(t, k)
		if err != nil || !found {
			t.Fatalf("Get of the row above MaxValue = %v, %v", found, err)
		}
		wantBlob(t, "Get", got, blobBase, data)
		wantTooLarge(t, lower, 1500)
		var deleted bool
		if err := update(t, db, func(tx *bolttable.Tx) error { deleted, err = lower.blobs.Delete(tx, k); return err }); err != nil || !deleted {
			t.Errorf("Delete of the row above MaxValue = %v, %v", deleted, err)
		}
	})
}

// wantTooLarge requires a Put of n payload bytes to answer ErrTooLarge,
// class OutcomeRefused, and poison its transaction.
func wantTooLarge(t *testing.T, f *blobFixture, n int) {
	t.Helper()
	var first, second error
	err := update(t, f.db, func(tx *bolttable.Tx) error {
		first = f.blobs.Put(tx, blobKey(9, "big"), &bolttable.Blob{Base: blobBase, Data: make([]byte, n)})
		second = f.owners.Put(tx, 9, &row{N: 9})
		return nil
	})
	if !errors.Is(first, bolttable.ErrTooLarge) || bolttable.WriteOutcome(first) != bolttable.OutcomeRefused {
		t.Errorf("Put of %d payload bytes = %v (outcome %v), want ErrTooLarge, refused", n, first, bolttable.WriteOutcome(first))
	}
	if !errors.Is(second, bolttable.ErrTooLarge) || !errors.Is(err, bolttable.ErrTooLarge) {
		t.Errorf("the next Put = %v and Update = %v, want the poisoned transaction's fault", second, err)
	}
}

func TestBlobsLayoutRecordedInManifest(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	closeDB(t, f.db)
	if m := manifestOnFile(t, f.path, "app"); !bytes.Contains(m, []byte("opaque:test.payload")) {
		t.Errorf("manifest/app %q does not record the layout test.payload", m)
	}
}

func TestBlobOverwriteSnapshot(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	k := blobKey(1, "a")
	old, next := payload(6, 1<<20), payload(7, 1<<20)
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: old})
	filler := blobKey(2, "filler")
	f.put(t, filler, bolttable.Blob{Base: blobBase, Data: payload(8, 4<<20)})
	if err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.blobs.Delete(tx, filler); return err }); err != nil {
		t.Fatal(err)
	}
	held, release := make(chan bool), make(chan struct{})
	type read struct {
		got bolttable.Blob
		err error
	}
	viewed := make(chan read, 1)
	go func() {
		defer close(held)
		var got bolttable.Blob
		err := f.db.View(t.Context(), func(r *bolttable.ReadTx) error {
			held <- true
			<-release
			var err error
			got, _, err = f.blobs.Get(r, k)
			return err
		})
		viewed <- read{got, err}
	}()
	if !await(t, held, "the View's callback") {
		t.Fatalf("View = %v before its callback ran", await(t, viewed, "the View's answer").err)
	}
	written := make(chan error, 1)
	go func() {
		written <- f.db.Update(t.Context(), func(tx *bolttable.Tx) error {
			return f.blobs.Put(tx, k, &bolttable.Blob{Base: blobBase, Data: next})
		})
	}()
	err, answered := receive(written)
	close(release)
	if !answered {
		err = await(t, written, "the overwrite after the View's release")
	}
	v := await(t, viewed, "the held View's end")
	if !answered {
		t.Error("the overwrite waited on the held View")
	}
	if err != nil {
		t.Errorf("the overwrite = %v", err)
	}
	if v.err != nil {
		t.Fatal(v.err)
	}
	wantBlob(t, "the held View", v.got, blobBase, old)
	got, _, err := f.get(t, k)
	if err != nil {
		t.Fatal(err)
	}
	wantBlob(t, "a View after the overwrite", got, blobBase, next)
}

func TestBlobDeletedWithOwner(t *testing.T) {
	var touched []bolttable.Subject
	o := storeOptions()
	o.BeforeCommit = func(_ *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		touched = p.Touched
		return p.Touched, nil
	}
	f := newBlobFixture(t, o, 0)
	f.putOwner(t, 1)
	f.putOwner(t, 2)
	for _, k := range [][]byte{blobKey(1, "a"), blobKey(1, "b"), blobKey(2, "a")} {
		f.put(t, k, bolttable.Blob{Base: blobBase, Data: k})
	}
	if err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.owners.Delete(tx, 1); return err }); err != nil {
		t.Fatal(err)
	}
	for _, k := range [][]byte{blobKey(1, "a"), blobKey(1, "b")} {
		if _, ok := storedRow(t, f.db, f.blobs, k); ok {
			t.Errorf("blob %x outlived its owner", k)
		}
	}
	if _, ok := storedRow(t, f.db, f.blobs, blobKey(2, "a")); !ok {
		t.Error("the other owner's blob was deleted")
	}
	var want []bolttable.Subject
	for _, s := range []func() (bolttable.Subject, error){
		func() (bolttable.Subject, error) { return f.owners.Subject(1) },
		func() (bolttable.Subject, error) { return f.blobs.Subject(blobKey(1, "a")) },
		func() (bolttable.Subject, error) { return f.blobs.Subject(blobKey(1, "b")) },
	} {
		sub, err := s()
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, sub)
	}
	if !sameSubjects(touched, want) {
		t.Errorf("the delete touched %q, want %q, one each", touched, want)
	}
	wantClean(t, f.db)
}

// sameSubjects reports whether a and b hold the same subjects, each
// once, in any order.
func sameSubjects(a, b []bolttable.Subject) bool {
	key := func(s []bolttable.Subject) []string {
		out := make([]string, 0, len(s))
		for _, x := range s {
			out = append(out, string(x))
		}
		slices.Sort(out)
		return out
	}
	return slices.Equal(key(a), key(b))
}

func TestUndecodableBlobHeaderDeletedWithDeleteDamaged(t *testing.T) {
	f := newBlobFixture(t, storeOptions(), 0)
	k := blobKey(1, "a")
	f.put(t, k, bolttable.Blob{Base: blobBase, Data: []byte("payload")})
	valid := f.stored(t, k)
	plantRow(t, f.db, f.blobs, k, append([]byte{2}, valid[1:]...))
	fp := fingerprintIn(t, f.db, k)
	err := update(t, f.db, func(tx *bolttable.Tx) error { _, err := f.blobs.Delete(tx, k); return err })
	wantCorruptIn(t, "Delete", err, "blobs", bolttable.CorruptRowValue, "", fp)
	deleted, err := deleteDamaged(t, f.db, f.blobs, k)
	if err != nil || !deleted {
		t.Fatalf("DeleteDamaged = %v, %v", deleted, err)
	}
	if got := indexStored(t, f.db, f.bySize); len(got) != 0 {
		t.Errorf("by_size holds %d entries after DeleteDamaged, want none", len(got))
	}
	if _, ok := storedRow(t, f.db, f.blobs, k); ok {
		t.Error("the row is still stored after DeleteDamaged")
	}
}
