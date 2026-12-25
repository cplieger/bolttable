package bolttable_test

import (
	"encoding/binary"
	"hash/fnv"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// The page layout of bbolt v1.5.1 (internal/common/page.go, meta.go,
// bucket.go), written here from the engine's source so the crafted files
// do not depend on the code under test.
const (
	craftPageSize = 4096
	branchFlag    = 0x01
	leafFlag      = 0x02
	metaFlag      = 0x04
	freelistFlag  = 0x10
	bucketFlag    = 0x01
)

var le = binary.LittleEndian

// craft builds a bbolt file page by page: meta pages 0 and 1, then the
// pages the test places. The chosen meta (page 1, the higher txid) names
// root, freelist and pgid.
type craft struct {
	pages    map[uint64][]byte
	root     uint64
	freelist uint64
	pgid     uint64
	// swap writes every meta field big-endian, as a big-endian host would.
	swap bool
	// ps is the page size; zero means craftPageSize.
	ps int
}

func (c *craft) pageSize() int {
	if c.ps == 0 {
		return craftPageSize
	}
	return c.ps
}

// elem is one leaf element: a key and a value, or a sub-bucket whose value
// is a bucket header with an optional inline page.
type elem struct {
	bucket     bool
	key, value []byte
}

// child is one branch element: its first key and the page it points to.
type child struct {
	key  []byte
	page uint64
}

// baseCraft is the smallest valid file: an empty freelist at page 2 and an
// empty root leaf at page 3.
func baseCraft() *craft {
	c := &craft{pages: map[uint64][]byte{}, root: 3, freelist: 2, pgid: 4}
	c.freelistPage(2, 0)
	c.leaf(3, 0)
	return c
}

func (c *craft) page(id uint64, flags uint16, count int, overflow uint32) []byte {
	p := make([]byte, c.pageSize()*(int(overflow)+1))
	le.PutUint64(p[0:], id)
	le.PutUint16(p[8:], flags)
	le.PutUint16(p[10:], uint16(count))
	le.PutUint32(p[12:], overflow)
	c.pages[id] = p
	return p
}

// leafBytes lays out a leaf page's elements after a header in p.
func leafBytes(p []byte, elems []elem) {
	data := 16 + 16*len(elems)
	for i, e := range elems {
		at := 16 + 16*i
		var flags uint32
		if e.bucket {
			flags = bucketFlag
		}
		le.PutUint32(p[at:], flags)
		le.PutUint32(p[at+4:], uint32(data-at))
		le.PutUint32(p[at+8:], uint32(len(e.key)))
		le.PutUint32(p[at+12:], uint32(len(e.value)))
		data += copy(p[data:], e.key)
		data += copy(p[data:], e.value)
	}
}

func (c *craft) leaf(id uint64, overflow uint32, elems ...elem) {
	leafBytes(c.page(id, leafFlag, len(elems), overflow), elems)
}

func (c *craft) branch(id uint64, children ...child) {
	p := c.page(id, branchFlag, len(children), 0)
	data := 16 + 16*len(children)
	for i, ch := range children {
		at := 16 + 16*i
		le.PutUint32(p[at:], uint32(data-at))
		le.PutUint32(p[at+4:], uint32(len(ch.key)))
		le.PutUint64(p[at+8:], ch.page)
		data += copy(p[data:], ch.key)
	}
}

func (c *craft) freelistPage(id uint64, overflow uint32, ids ...uint64) {
	p := c.page(id, freelistFlag, len(ids), overflow)
	for i, x := range ids {
		le.PutUint64(p[16+8*i:], x)
	}
}

// bucketValue is a sub-bucket's value: its root page, or 0 and an inline
// leaf page of elems.
func bucketValue(root uint64, inline ...elem) []byte {
	v := make([]byte, 16)
	le.PutUint64(v, root)
	if root != 0 {
		return v
	}
	size := 16
	for _, e := range inline {
		size += 16 + len(e.key) + len(e.value)
	}
	p := make([]byte, size)
	le.PutUint16(p[8:], leafFlag)
	le.PutUint16(p[10:], uint16(len(inline)))
	leafBytes(p, inline)
	return append(v, p...)
}

func (c *craft) meta(id, txid uint64) []byte {
	p := make([]byte, c.pageSize())
	le.PutUint64(p[0:], id)
	le.PutUint16(p[8:], metaFlag)
	var order binary.ByteOrder = le
	if c.swap {
		order = binary.BigEndian
	}
	m := p[16:]
	order.PutUint32(m[0:], 0xED0CDAED)
	order.PutUint32(m[4:], 2)
	order.PutUint32(m[8:], uint32(c.pageSize()))
	order.PutUint64(m[16:], c.root)
	order.PutUint64(m[32:], c.freelist)
	order.PutUint64(m[40:], c.pgid)
	order.PutUint64(m[48:], txid)
	h := fnv.New64a()
	_, _ = h.Write(m[:56])
	order.PutUint64(m[56:], h.Sum64())
	return p
}

// bytes assembles the file: pgid pages, each placed page at its offset in
// ascending order, so a page overwrites the tail of a lower page's span.
func (c *craft) bytes() []byte {
	ps := c.pageSize()
	b := make([]byte, int(c.pgid)*ps)
	copy(b, c.meta(0, 4))
	copy(b[ps:], c.meta(1, 5))
	for _, id := range slices.Sorted(maps.Keys(c.pages)) {
		if int(id)*ps < len(b) {
			copy(b[int(id)*ps:], c.pages[id])
		}
	}
	return b
}

// writeCraft writes b to a 0600 file and answers its path.
func writeCraft(t testing.TB, b []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "x.db")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
