package bolttable_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/bolttable/v2"
	"go.etcd.io/bbolt"
)

// checkFile runs the page checks over the file b through a read-only
// descriptor, as an open does, and requires the file unchanged after.
func checkFile(t *testing.T, b []byte) error {
	t.Helper()
	path := writeCraft(t, b)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	_, cerr := bolttable.CheckPages(f, int64(len(b)))
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(after, b) {
		t.Errorf("the file changed under the check (%v)", err)
	}
	return cerr
}

func readRefused(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrReadFault) || errors.Is(err, bolttable.ErrInvalidFile) {
		t.Fatalf("err = %v, want ErrReadFault and not ErrInvalidFile", err)
	}
	if !strings.Contains(err.Error(), "page read") {
		t.Errorf("%q does not name the page read", err)
	}
}

// refusedNaming requires err to match ErrInvalidFile and name check.
func refusedNaming(t *testing.T, err error, check string) {
	t.Helper()
	if !errors.Is(err, bolttable.ErrInvalidFile) {
		t.Fatalf("err = %v, want ErrInvalidFile", err)
	}
	if !strings.Contains(err.Error(), check) {
		t.Errorf("%q does not name %q", err, check)
	}
}

const overlapsReserved = "reachable page overlaps a meta or freelist page"

func TestWalkRefusesFreelistOverlap(t *testing.T) {
	for _, c := range []struct {
		name  string
		build func() *craft
		check string
	}{
		{"a leaf overflow span covering the freelist page", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 2, freelist: 3, pgid: 4}
			c.leaf(2, 1, elem{key: []byte("k"), value: []byte("v")})
			c.freelistPage(3, 0)
			return c
		}, overlapsReserved},
		{"a branch child on the freelist's overflow page", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 4, freelist: 2, pgid: 6}
			c.freelistPage(2, 1)
			c.branch(4, child{[]byte("a"), 5}, child{[]byte("m"), 3})
			c.leaf(5, 0, elem{key: []byte("a"), value: []byte("v")})
			return c
		}, overlapsReserved},
		{"a branch child on meta page 1", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 4, freelist: 2, pgid: 6}
			c.freelistPage(2, 0)
			c.branch(4, child{[]byte("a"), 5}, child{[]byte("m"), 1})
			c.leaf(5, 0, elem{key: []byte("a"), value: []byte("v")})
			return c
		}, overlapsReserved},
		{"a freelist span reaching the high-water mark", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 2, freelist: 3, pgid: 4}
			c.leaf(2, 0)
			c.freelistPage(3, 1)
			return c
		}, "freelist check"},
	} {
		t.Run(c.name, func(t *testing.T) { refusedNaming(t, checkFile(t, c.build().bytes()), c.check) })
	}
}

func TestWalkChecksPageIdentity(t *testing.T) {
	for _, c := range []struct {
		name string
		page uint64
	}{{"freelist header", 2}, {"leaf header", 3}} {
		t.Run(c.name, func(t *testing.T) {
			cr := baseCraft()
			cr.leaf(3, 0, elem{key: []byte("k"), value: []byte("v")})
			le.PutUint64(cr.pages[c.page], 9)
			refusedNaming(t, checkFile(t, cr.bytes()), "page id")
		})
	}
}

// smallPages is a valid file of pgid 512-byte pages, a size bbolt opens
// only when the file holds the 4 KiB it reads for the first meta page.
func smallPages(pgid uint64) *craft {
	c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: pgid, ps: 512}
	c.freelistPage(2, 0)
	c.leaf(3, 0)
	return c
}

// overflowPages is a valid file whose root branch reaches a leaf with
// one overflow page.
func overflowPages() *craft {
	c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 6}
	c.freelistPage(2, 0)
	c.branch(3, child{key: []byte("a"), page: 4})
	c.leaf(4, 1, elem{key: []byte("a"), value: []byte("1")})
	return c
}

// validPages is a small valid file: a freelist listing page 7, a root
// leaf and a one-page overflow span at 4.
func validPages() *craft {
	c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 8}
	c.freelistPage(2, 0, 7)
	c.leaf(3, 0, elem{key: []byte("a"), value: []byte("1")}, elem{key: []byte("big"), value: []byte("x")})
	c.leaf(4, 1)
	return c
}

// pageCheckCase is one file the page checks judge: check names the
// refusal of a file that does not pass.
type pageCheckCase struct {
	name   string
	bytes  func() []byte
	check  string
	passes bool
}

// pageCheckCases runs through the checks alone here and through every
// open in TestInvalidFileUntouched.
var pageCheckCases = []pageCheckCase{
	{"a valid file", func() []byte { return validPages().bytes() }, "", true},
	{"an empty file", func() []byte { return nil }, "meta check", false},
	{"a file of zeros", func() []byte { return make([]byte, 4*craftPageSize) }, "meta check", false},
	{"both meta checksums broken", func() []byte {
		b := validPages().bytes()
		b[16+56]++
		b[craftPageSize+16+56]++
		return b
	}, "meta check", false},
	{"the chosen meta broken falls back to the other", func() []byte {
		b := validPages().bytes()
		b[craftPageSize+16+56]++
		return b
	}, "", true},
	{"meta pages a big-endian host wrote", func() []byte {
		c := validPages()
		c.swap = true
		return c.bytes()
	}, "meta check", false},
	{"truncated", func() []byte {
		b := validPages().bytes()
		return b[:len(b)-craftPageSize]
	}, "file length", false},
	{"small pages in a file shorter than the engine's first meta read", func() []byte { return smallPages(4).bytes() }, "meta check", false},
	{"small pages in a file the engine's first meta read covers", func() []byte { return smallPages(8).bytes() }, "", true},
	{"a root branch over an overflowed leaf", func() []byte { return overflowPages().bytes() }, "", true},
	{"a freelist listing a page twice", func() []byte {
		c := validPages()
		c.freelistPage(2, 0, 7, 6, 7)
		return c.bytes()
	}, "freelist check", false},
	{"a freelist listing a meta page", func() []byte {
		c := validPages()
		c.freelistPage(2, 0, 1)
		return c.bytes()
	}, "freelist check", false},
	{"a freelist listing a page past the high-water mark", func() []byte {
		c := validPages()
		c.freelistPage(2, 0, 8)
		return c.bytes()
	}, "freelist check", false},
	{"a freelist listing a reachable leaf page", func() []byte {
		c := validPages()
		c.freelistPage(2, 0, 3)
		return c.bytes()
	}, "freelist overlaps reachable page", false},
	{"a freelist listing a member of an overflow span", func() []byte {
		c := validPages()
		c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: bucketValue(4)})
		c.freelistPage(2, 0, 5)
		return c.bytes()
	}, "freelist overlaps reachable page", false},
	{"a freelist listing a page of its own overflow span", func() []byte {
		c := validPages()
		c.pgid = 9
		delete(c.pages, 3)
		c.freelistPage(2, 1, 3)
		c.leaf(4, 0, elem{key: []byte("a"), value: []byte("1")})
		c.root = 4
		return c.bytes()
	}, "freelist check", false},
	{"a freelist page with another page's flags", func() []byte {
		c := validPages()
		c.leaf(2, 0)
		return c.bytes()
	}, "freelist check", false},
	{"a page size below the meta", func() []byte {
		b := validPages().bytes()
		for _, at := range []int{0, craftPageSize} {
			m := b[at+16:]
			le.PutUint32(m[8:], 32)
			rechecksum(m)
		}
		return b
	}, "meta check", false},
}

func TestPageChecks(t *testing.T) {
	for _, c := range pageCheckCases {
		t.Run(c.name, func(t *testing.T) {
			err := checkFile(t, c.bytes())
			if c.passes {
				if err != nil {
					t.Fatalf("err = %v, want the file accepted", err)
				}
				return
			}
			refusedNaming(t, err, c.check)
		})
	}
}

// readFailsAt fails one read only: a failing reread could mask a probe
// whose error the check ignored.
type readFailsAt struct {
	b    []byte
	at   int64
	skip int
	err  error
}

func (r *readFailsAt) ReadAt(p []byte, off int64) (int, error) {
	if r.skip >= 0 && off <= r.at && r.at < off+int64(len(p)) {
		r.skip--
		if r.skip < 0 {
			return 0, r.err
		}
	}
	return bytes.NewReader(r.b).ReadAt(p, off)
}

func TestPageReadFailureRefuses(t *testing.T) {
	damagedFirst := validPages().bytes()
	damagedFirst[16+56]++
	const path = "/s3cr3t-tenant/app.db"
	for _, c := range []struct {
		name string
		b    []byte
		at   int64
		skip int
	}{
		{"the first meta page", validPages().bytes(), 0, 0},
		{"the first meta page read again after the page size", validPages().bytes(), 0, 1},
		{"the second meta page", validPages().bytes(), craftPageSize, 0},
		{"the page size search after a damaged first meta", damagedFirst, 1024, 0},
		{"the freelist page's header", validPages().bytes(), 2 * craftPageSize, 0},
		{"the freelist page's IDs", validPages().bytes(), 2*craftPageSize + 16, 1},
		{"a reachable page's header", validPages().bytes(), 3 * craftPageSize, 0},
		{"a reachable page's span", validPages().bytes(), 3 * craftPageSize, 1},
		{"a reachable page's overflow page", overflowPages().bytes(), 5 * craftPageSize, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := &readFailsAt{b: c.b, at: c.at, skip: c.skip, err: &fs.PathError{Op: "read", Path: path, Err: syscall.EIO}}
			_, err := bolttable.CheckPages(r, int64(len(c.b)))
			readRefused(t, err)
			if !errors.Is(err, syscall.EIO) {
				t.Errorf("err = %v, want the read's EIO", err)
			}
			if _, ok := errors.AsType[*fs.PathError](err); ok || strings.Contains(fmt.Sprintf("%+v", err), path) {
				t.Errorf("err = %+v, want the errno without the read's path", err)
			}
		})
	}
}

// rechecksum recomputes a little-endian meta's checksum after an edit.
func rechecksum(m []byte) {
	h := fnv.New64a()
	_, _ = h.Write(m[:56])
	le.PutUint64(m[56:], h.Sum64())
}

func TestWalkRefusals(t *testing.T) {
	for _, c := range []struct {
		name  string
		build func() *craft
		check string
	}{
		{"a page reached twice", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 5}
			c.freelistPage(2, 0)
			c.branch(3, child{[]byte("a"), 4}, child{[]byte("m"), 4})
			c.leaf(4, 0, elem{key: []byte("a"), value: []byte("v")})
			return c
		}, "page reached twice"},
		{"a branch that reaches itself", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 4}
			c.freelistPage(2, 0)
			c.branch(3, child{[]byte("a"), 3})
			return c
		}, "page reached twice"},
		{"a child at the high-water mark", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 4}
			c.freelistPage(2, 0)
			c.branch(3, child{[]byte("a"), 4})
			return c
		}, "page past the high-water mark"},
		{"an overflow span reaching the high-water mark", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 4}
			c.freelistPage(2, 0)
			c.leaf(3, 1, elem{key: []byte("a"), value: []byte("v")})
			c.pages[3] = c.pages[3][:craftPageSize]
			return c
		}, "page past the high-water mark"},
		{"a root on a page of another type", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 4}
			c.freelistPage(2, 0)
			c.page(3, metaFlag, 0, 0)
			return c
		}, "page type"},
		{"an element count past its page", func() *craft {
			c := baseCraft()
			c.page(3, leafFlag, 300, 0)
			return c
		}, "element past its page"},
		{"a branch with no elements", func() *craft {
			c := baseCraft()
			c.page(3, branchFlag, 0, 0)
			return c
		}, "element past its page"},
		{"a key past its page", func() *craft {
			c := baseCraft()
			c.leaf(3, 0, elem{key: []byte("a"), value: []byte("v")})
			le.PutUint32(c.pages[3][16+8:], craftPageSize)
			return c
		}, "element past its page"},
		{"a branch key past its page", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 5}
			c.freelistPage(2, 0)
			c.branch(3, child{[]byte("a"), 4})
			c.leaf(4, 0)
			le.PutUint32(c.pages[3][16:], craftPageSize)
			return c
		}, "element past its page"},
		{"a sub-bucket value shorter than its header", func() *craft {
			c := baseCraft()
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: []byte{1, 2, 3}})
			return c
		}, "element past its page"},
		{"an inline page whose elements pass its value", func() *craft {
			c := baseCraft()
			v := bucketValue(0, elem{key: []byte("k"), value: []byte("v")})
			le.PutUint16(v[16+10:], 9)
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: v})
			return c
		}, "element past its page"},
		{"an inline page of another type", func() *craft {
			c := baseCraft()
			v := bucketValue(0, elem{key: []byte("k"), value: []byte("v")})
			le.PutUint16(v[16+8:], branchFlag)
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: v})
			return c
		}, "page type"},
		{"an inline page with a duplicate key", func() *craft {
			c := baseCraft()
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: bucketValue(0,
				elem{key: []byte("k"), value: []byte("1")}, elem{key: []byte("k"), value: []byte("2")})})
			return c
		}, "key order"},
		{"an inline page with keys out of order", func() *craft {
			c := baseCraft()
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: bucketValue(0,
				elem{key: []byte("b"), value: []byte("1")}, elem{key: []byte("a"), value: []byte("2")})})
			return c
		}, "key order"},
		{"a sub-bucket root in the freelist", func() *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 5}
			c.freelistPage(2, 0, 4)
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: bucketValue(4)})
			c.leaf(4, 0)
			return c
		}, "freelist overlaps reachable page"},
		{"a bucket nested in an inline page reaching a reserved page", func() *craft {
			c := baseCraft()
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: bucketValue(0,
				elem{bucket: true, key: []byte("inner"), value: bucketValue(2)})})
			return c
		}, overlapsReserved},
	} {
		t.Run(c.name, func(t *testing.T) { refusedNaming(t, checkFile(t, c.build().bytes()), c.check) })
	}
}

// engineFile builds a bbolt file with fill and answers its bytes.
func engineFile(t testing.TB, fill func(tx *bbolt.Tx) error) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bbolt.Open(path, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fill != nil {
		if err := db.Update(fill); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// manyLevels fills tx with nested buckets, inline and not, overflow
// values and enough keys for branch pages, then deletes some so the
// freelist lists pages.
func manyLevels(tx *bbolt.Tx) error {
	top, err := tx.CreateBucket([]byte("app"))
	if err != nil {
		return err
	}
	for i := range 5000 {
		if err := top.Put(fmt.Appendf(nil, "row-%06d", i), bytes.Repeat([]byte{'v'}, 200)); err != nil {
			return err
		}
	}
	sub, err := top.CreateBucket([]byte("sub"))
	if err != nil {
		return err
	}
	for i := range 20 {
		if err := sub.Put(fmt.Appendf(nil, "big-%d", i), bytes.Repeat([]byte{'o'}, 64<<10)); err != nil {
			return err
		}
	}
	small, err := top.CreateBucket([]byte("small"))
	if err != nil {
		return err
	}
	inner, err := small.CreateBucket([]byte("inner"))
	if err != nil {
		return err
	}
	return inner.Put([]byte("k"), []byte("v"))
}

func TestWalkAcceptsEngineFiles(t *testing.T) {
	t.Run("a new file", func(t *testing.T) {
		if err := checkFile(t, engineFile(t, nil)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a multi-level file with sub-buckets, overflow values and free pages", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "x.db")
		db, err := bbolt.Open(path, 0o600, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Update(manyLevels); err != nil {
			t.Fatal(err)
		}
		err = db.Update(func(tx *bbolt.Tx) error {
			b := tx.Bucket([]byte("app"))
			for i := 0; i < 5000; i += 3 {
				if err := b.Delete(fmt.Appendf(nil, "row-%06d", i)); err != nil {
					return err
				}
			}
			return b.Bucket([]byte("sub")).Delete([]byte("big-3"))
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkFile(t, b); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("a crafted file the engine reads", func(t *testing.T) {
		c := baseCraft()
		c.pgid = 5
		c.leaf(3, 0, elem{key: []byte("a"), value: []byte("1")}, elem{bucket: true, key: []byte("b"), value: bucketValue(4)})
		c.leaf(4, 0, elem{key: []byte("in"), value: []byte("2")})
		b := c.bytes()
		if err := checkFile(t, b); err != nil {
			t.Fatal(err)
		}
		db, err := bbolt.Open(writeCraft(t, b), 0o600, &bbolt.Options{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		err = db.View(func(tx *bbolt.Tx) error {
			if got := tx.Bucket([]byte("b")).Get([]byte("in")); string(got) != "2" {
				return fmt.Errorf("the engine reads %q", got)
			}
			for err := range tx.Check() {
				return err
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestLayoutReadThroughCheckedPages(t *testing.T) {
	layout := []byte{0, 0, 0, 3}
	for _, c := range []struct {
		name  string
		fill  func(tx *bbolt.Tx) error
		found bool
	}{
		{"a library bucket among many buckets and rows", func(tx *bbolt.Tx) error {
			if err := manyLevels(tx); err != nil {
				return err
			}
			for i := range 300 {
				if _, err := tx.CreateBucket(fmt.Appendf(nil, "ns-%03d", i)); err != nil {
					return err
				}
			}
			lib, err := tx.CreateBucket(bolttable.LibraryBucket)
			if err != nil {
				return err
			}
			for i := range 2000 {
				if err := lib.Put(fmt.Appendf(nil, "k-%05d", i), []byte("x")); err != nil {
					return err
				}
			}
			return lib.Put(bolttable.LayoutKeyName, layout)
		}, true},
		{"an inline library bucket", func(tx *bbolt.Tx) error {
			lib, err := tx.CreateBucket(bolttable.LibraryBucket)
			if err != nil {
				return err
			}
			return lib.Put(bolttable.LayoutKeyName, layout)
		}, true},
		{"no library bucket", nil, false},
		{"a library bucket without the key", func(tx *bbolt.Tx) error {
			lib, err := tx.CreateBucket(bolttable.LibraryBucket)
			if err != nil {
				return err
			}
			return lib.Put([]byte("layoutx"), layout)
		}, false},
		{"a sub-bucket at the layout key", func(tx *bbolt.Tx) error {
			lib, err := tx.CreateBucket(bolttable.LibraryBucket)
			if err != nil {
				return err
			}
			_, err = lib.CreateBucket(bolttable.LayoutKeyName)
			return err
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := engineFile(t, c.fill)
			got, ok, err := bolttable.ReadLayout(bytes.NewReader(b), int64(len(b)))
			if err != nil {
				t.Fatal(err)
			}
			if ok != c.found || (ok && !bytes.Equal(got, layout)) {
				t.Errorf("ReadLayout = %x, %v, want %x, %v", got, ok, layout, c.found)
			}
		})
	}
}

// TestCheckRefusesAPageThatHidesElements: a changed element count refuses the
// file, where the engine would answer that the elements are not stored.
func TestCheckRefusesAPageThatHidesElements(t *testing.T) {
	kv := func(k string) elem { return elem{key: []byte(k), value: []byte("v")} }
	for _, c := range []struct {
		name  string
		build func(count uint16) *craft
		have  uint16
	}{
		{"a leaf page", func(count uint16) *craft {
			c := baseCraft()
			c.leaf(3, 0, kv("a"), kv("b"))
			le.PutUint16(c.pages[3][10:], count)
			return c
		}, 2},
		{"a branch page", func(count uint16) *craft {
			c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 6}
			c.freelistPage(2, 0)
			c.branch(3, child{[]byte("a"), 4}, child{[]byte("m"), 5})
			c.leaf(4, 0, kv("a"))
			c.leaf(5, 0, kv("m"))
			le.PutUint16(c.pages[3][10:], count)
			return c
		}, 2},
		{"an inline page", func(count uint16) *craft {
			c := baseCraft()
			v := bucketValue(0, kv("k"))
			le.PutUint16(v[16+10:], count)
			c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: v})
			return c
		}, 1},
	} {
		for count := range c.have + 2 {
			t.Run(fmt.Sprintf("%s of %d that lists %d", c.name, c.have, count), func(t *testing.T) {
				err := checkFile(t, c.build(count).bytes())
				if count != c.have {
					refusedNaming(t, err, "element past its page")
				} else if err != nil {
					t.Errorf("the undamaged file: %v", err)
				}
			})
		}
	}
}

// TestCheckRefusesAShortenedElement: a page's element that lists fewer bytes
// than it holds refuses the file, where a read would answer a cut value. An
// inline page ends with its last element, so there even a cut that leaves
// only zeros behind is seen.
func TestCheckRefusesAShortenedElement(t *testing.T) {
	inline := func(value string) *craft {
		c := baseCraft()
		v := bucketValue(0, elem{key: []byte("k"), value: []byte(value)})
		le.PutUint32(v[16+16+12:], uint32(len(value)-1))
		c.leaf(3, 0, elem{bucket: true, key: []byte("sub"), value: v})
		return c
	}
	leaf := baseCraft()
	leaf.leaf(3, 0, elem{key: []byte("a"), value: []byte("v")}, elem{key: []byte("b"), value: []byte("4242")})
	le.PutUint32(leaf.pages[3][16+16+12:], 3)
	middle := baseCraft()
	middle.leaf(3, 0, elem{key: []byte("a"), value: []byte("4242")}, elem{key: []byte("b"), value: []byte("v")})
	le.PutUint32(middle.pages[3][16+12:], 3)
	branch := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 5}
	branch.freelistPage(2, 0)
	branch.branch(3, child{[]byte("aa"), 4})
	branch.leaf(4, 0, elem{key: []byte("aa"), value: []byte("v")})
	le.PutUint32(branch.pages[3][16+4:], 1)
	for _, c := range []struct {
		name string
		file *craft
	}{
		{"a leaf page", leaf},
		{"an element before the last", middle},
		{"a branch page", branch},
		{"an inline page", inline("4242")},
		{"an inline page whose value ends in a zero", inline("424\x00")},
	} {
		t.Run(c.name, func(t *testing.T) {
			refusedNaming(t, checkFile(t, c.file.bytes()), "element past its page")
		})
	}
}

// TestCheckAcceptsWhatTheEngineWrites: whatever is put and deleted, no file
// of the engine's own is refused.
func TestCheckAcceptsWhatTheEngineWrites(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := bbolt.Open(path, 0o600, &bbolt.Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for round := range 120 {
		if err := db.Update(func(tx *bbolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists([]byte{'a' + byte(r.IntN(3))})
			if err != nil {
				return err
			}
			for range r.IntN(600) {
				k := binary.BigEndian.AppendUint64(nil, uint64(r.IntN(5000)))
				if r.IntN(5) == 0 {
					k = append(k, make([]byte, r.IntN(900))...)
				}
				if r.IntN(100) < 30+round%60 {
					err = b.Delete(k)
				} else {
					err = b.Put(k, bytes.Repeat([]byte{0xA5}, r.IntN(300)))
				}
				if err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bolttable.CheckPages(bytes.NewReader(b), int64(len(b))); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}
}
