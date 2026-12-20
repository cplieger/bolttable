package bolttable_test

import (
	"bytes"
	"hash/fnv"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// fuzzFile lays out a file of size bytes as bbolt v1.5.1 does: both meta
// pages recording ps, root, freelist and pgid, a freelist page header with
// flags, count, overflow and its first slot, then IDs from id upwards, and
// a root page header with rootFlags and rootCount. Page 1's meta goes
// first, so a page too small for a meta cannot overwrite page 0's.
func fuzzFile(ps uint32, root, freelist, pgid uint64, flags, count uint16, overflow uint32, first, id uint64, rootFlags, rootCount, size uint16) []byte {
	data := make([]byte, size)
	for _, txid := range []uint64{1, 0} {
		at := txid * uint64(ps)
		if at+16+64 > uint64(len(data)) {
			continue
		}
		le.PutUint64(data[at:], txid)
		le.PutUint16(data[at+8:], metaFlag)
		m := data[at+16 : at+16+64]
		le.PutUint32(m[0:], 0xED0CDAED)
		le.PutUint32(m[4:], 2)
		le.PutUint32(m[8:], ps)
		le.PutUint64(m[16:], root)
		le.PutUint64(m[32:], freelist)
		le.PutUint64(m[40:], pgid)
		le.PutUint64(m[48:], txid)
		h := fnv.New64a()
		_, _ = h.Write(m[:56])
		le.PutUint64(m[56:], h.Sum64())
	}
	if ps == 0 {
		return data
	}
	pages := uint64(len(data)) / uint64(ps)
	if root < pages && len(data[root*uint64(ps):]) >= 16 {
		p := data[root*uint64(ps):]
		le.PutUint64(p[0:], root)
		le.PutUint16(p[8:], rootFlags)
		le.PutUint16(p[10:], rootCount)
	}
	if freelist >= pages || len(data[freelist*uint64(ps):]) < 16+8 {
		return data
	}
	p := data[freelist*uint64(ps):]
	le.PutUint64(p[0:], freelist)
	le.PutUint16(p[8:], flags)
	le.PutUint16(p[10:], count)
	le.PutUint32(p[12:], overflow)
	le.PutUint64(p[16:], first)
	for i := 24; i+8 <= len(p); i += 8 {
		le.PutUint64(p[i:], id)
		id++
	}
	return data
}

// assertBoltWalks fails the test when bbolt panics, faults or reads out of
// range opening data, loading its synced freelist or reading every bucket and
// record, the reads after mapping that CheckPages vouches for. An error
// bbolt returns is its own refusal. A file with no synced freelist opens
// without the preload: bbolt rebuilds that freelist in a goroutine the
// fault guard does not cover, and its panic escapes Open with the file
// still mapped and open (v1.5.1 db.go loadFreelist, freepages).
func assertBoltWalks(t *testing.T, data []byte, synced bool) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if v := recover(); v != nil {
			t.Fatalf("bbolt panicked reading an accepted file: %v", v)
		}
	}()
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{ReadOnly: true, PreLoadFreelist: synced})
	if err != nil {
		return
	}
	defer func() { _ = db.Close() }()
	// Tx.ForEach hands a record at the root a nil bucket (v1.5.1 tx.go).
	var walk func(b *bbolt.Bucket) error
	walk = func(b *bbolt.Bucket) error {
		if b == nil {
			return nil
		}
		return b.ForEach(func(k, v []byte) error {
			if v != nil {
				return nil
			}
			return walk(b.Bucket(k))
		})
	}
	_ = returns(t, "the View", func() error {
		return db.View(func(tx *bbolt.Tx) error {
			return tx.ForEach(func(_ []byte, b *bbolt.Bucket) error { return walk(b) })
		})
	})
}

// FuzzCheckPages: whatever the stored bytes, the check answers without
// panicking, bbolt opens and reads a file it accepts without panicking,
// and that file's high-water mark fits its length and its freelist, when
// it has one, lies inside that mark.
func FuzzCheckPages(f *testing.F) {
	const noFreelist = ^uint64(0)
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(1), uint32(0), uint64(3), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(0), uint32(2), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Add(uint32(4096), uint64(3), noFreelist, uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(3), uint16(16384))
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(branchFlag), uint16(1), uint16(16384))
	f.Add(uint32(4096), uint64(3), noFreelist, uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(branchFlag), uint16(0), uint16(16384))
	f.Add(uint32(4096), uint64(2), uint64(2), uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Add(uint32(8), uint64(60), uint64(50), uint64(600), uint16(freelistFlag), uint16(0xFFFF), uint32(0), uint64(1<<61-2), uint64(3), uint16(leafFlag), uint16(0), uint16(8192))
	f.Add(uint32(8), uint64(20), uint64(10), uint64(100), uint16(freelistFlag), uint16(0xFFFF), uint32(0), uint64(1<<28), uint64(3), uint16(leafFlag), uint16(0), uint16(8192))
	f.Add(uint32(79), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(4096))
	f.Add(uint32(80), uint64(3), uint64(2), uint64(4), uint16(freelistFlag), uint16(1), uint32(0), uint64(3), uint64(3), uint16(leafFlag), uint16(0), uint16(4096))
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(0), uint16(freelistFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Add(uint32(4096), uint64(3), uint64(2), uint64(4), uint16(leafFlag), uint16(0), uint32(0), uint64(0), uint64(3), uint16(leafFlag), uint16(0), uint16(16384))
	f.Fuzz(func(t *testing.T, ps uint32, root, freelist, pgid uint64, flags, count uint16, overflow uint32, first, id uint64, rootFlags, rootCount, size uint16) {
		data := fuzzFile(ps, root, freelist, pgid, flags, count, overflow, first, id, rootFlags, rootCount, size)
		highWater, err := bolttable.CheckPages(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return
		}
		assertBoltWalks(t, data, freelist != noFreelist)
		if uint64(ps) < 16+64 || highWater > uint64(len(data))/uint64(ps) {
			t.Fatalf("accepted page size %d, high-water mark %d in %d bytes", ps, highWater, len(data))
		}
		if freelist == noFreelist {
			return
		}
		if freelist < 2 || freelist >= highWater {
			t.Fatalf("accepted freelist page %d, high-water mark %d", freelist, highWater)
		}
		if of := uint64(le.Uint32(data[freelist*uint64(ps)+12:])); of >= highWater-freelist {
			t.Fatalf("accepted freelist page %d overflowing %d pages, high-water mark %d", freelist, of, highWater)
		}
	})
}
