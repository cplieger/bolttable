package bolttable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"io"
	"slices"
)

// The page layout of bbolt v1.5.1 (internal/common/page.go, meta.go and
// bucket.go). The module runs on little-endian hosts only, where bbolt
// writes every field little-endian, so a file a big-endian host wrote
// fails the meta check.
const (
	pageHeaderSize   = 16
	elementSize      = 16 // a branch and a leaf element are both 16 bytes
	metaSize         = 64
	metaMagic        = 0xED0CDAED
	metaVersion      = 2
	branchPageFlag   = 0x01
	leafPageFlag     = 0x02
	freelistPageFlag = 0x10
	bucketLeafFlag   = 0x01
	bucketHeaderSize = 16
	noFreelist       = ^uint64(0)
	engineFirstMeta  = 0x1000 // the bytes bbolt's getPageSizeFromFirstMeta must read at 0
)

var le = binary.LittleEndian

// The checks a refusal names.
const (
	checkMeta         = "meta check"
	checkLength       = "file length"
	checkFreelist     = "freelist check"
	checkRead         = "page read"
	faultFreeReached  = "freelist overlaps reachable page"
	faultReserved     = "reachable page overlaps a meta or freelist page"
	faultTwice        = "page reached twice"
	faultHighWater    = "page past the high-water mark"
	faultPageID       = "page id"
	faultPageType     = "page type"
	faultElement      = "element past its page"
	faultKeyOrder     = "key order"
	maxMetaPageSearch = 15 // bbolt's getPageSize tries 1 KiB to 16 MiB
)

func invalidFile(check, format string, args ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrInvalidFile, check, fmt.Sprintf(format, args...))
}

// fileMeta is the meta page bbolt opens a file with.
type fileMeta struct {
	pageSize, root, freelist, pgid uint64
}

// checkedPages is a file whose pages passed every check, read through the
// same descriptor.
type checkedPages struct {
	r     io.ReaderAt
	metas [2]metaRead // what validation read of both meta pages
	meta  fileMeta
}

// metaRead is the bytes of one meta page that validation read, at off.
type metaRead struct {
	b   []byte
	off uint64
}

// checkPages validates the size bytes of r before the engine maps them:
// the meta page bbolt would choose, the length it records, the freelist
// page, and every page reachable from the chosen meta. A file that fails
// a check answers ErrInvalidFile naming it, and a read that fails
// ErrReadFault; r is only read.
func checkPages(r io.ReaderAt, size int64) (*checkedPages, error) {
	if size < 0 {
		return nil, invalidFile(checkLength, "negative size")
	}
	m, metas, err := chosenMeta(r, uint64(size))
	if err != nil {
		return nil, err
	}
	if m.pgid > uint64(size)/m.pageSize {
		return nil, invalidFile(checkLength, "meta records %d pages of %d bytes, file holds %d bytes", m.pgid, m.pageSize, size)
	}
	fl, err := readFreelist(r, m)
	if err != nil {
		return nil, err
	}
	c := &checkedPages{r: r, meta: m, metas: metas}
	if err := c.walk(fl); err != nil {
		return nil, err
	}
	return c, nil
}

// readAt reads len(buf) bytes at off, which a check has kept inside the
// file; a failed read answers its projection, without the file's path.
func readAt(r io.ReaderAt, buf []byte, off uint64) error {
	_, err := r.ReadAt(buf, int64(off)) //nolint:gosec // off lies inside the file, whose size fits an int64
	return free(err)
}

// chosenMeta follows bbolt's open: the page size from the first valid meta
// page, then the valid meta of the two at that size with the higher txid.
// It also answers the bytes it read of both meta pages. A failed read
// refuses: the engine reads both meta pages again, so a page this check
// could not read must never stand as a damaged one.
func chosenMeta(r io.ReaderAt, size uint64) (fileMeta, [2]metaRead, error) {
	var reads [2]metaRead
	ps, ok, err := metaPageSize(r, size)
	if err != nil {
		return fileMeta{}, reads, err
	}
	if !ok {
		return fileMeta{}, reads, invalidFile(checkMeta, "no valid meta page")
	}
	if ps < pageHeaderSize+metaSize {
		return fileMeta{}, reads, invalidFile(checkMeta, "meta records page size %d", ps)
	}
	if size < 2*ps {
		return fileMeta{}, reads, invalidFile(checkMeta, "file of %d bytes holds no second meta page of %d bytes", size, ps)
	}
	m0, ok0, err := readMetaAt(r, 0, &reads[0])
	if err != nil {
		return fileMeta{}, reads, err
	}
	m1, ok1, err := readMetaAt(r, ps, &reads[1])
	if err != nil {
		return fileMeta{}, reads, err
	}
	a, okA, b, okB := m0, ok0, m1, ok1
	if m1.txid > m0.txid {
		a, okA, b, okB = m1, ok1, m0, ok0
	}
	switch {
	case okA:
		return fileMeta{pageSize: ps, root: a.root, freelist: a.freelist, pgid: a.pgid}, reads, nil
	case okB:
		return fileMeta{pageSize: ps, root: b.root, freelist: b.freelist, pgid: b.pgid}, reads, nil
	}
	return fileMeta{}, reads, invalidFile(checkMeta, "no valid meta page at page size %d", ps)
}

// metaPageSize is bbolt's getPageSize without its host page size guess:
// the first meta page's size in a file of at least engineFirstMeta bytes,
// else that of the first valid meta found at 1 KiB to 16 MiB, each probe
// inside size.
func metaPageSize(r io.ReaderAt, size uint64) (pageSize uint64, ok bool, err error) {
	var buf [pageHeaderSize + metaSize]byte
	if size >= engineFirstMeta {
		if err = readAt(r, buf[:], 0); err != nil {
			return 0, false, metaReadError("probing for meta", 0, err)
		}
		if m, valid := decodeMeta(buf[:]); valid {
			return uint64(m.pageSize), true, nil
		}
	}
	for i := range maxMetaPageSearch {
		pos := uint64(1024) << i
		if pos+1024 >= size {
			break
		}
		if err = readAt(r, buf[:], pos); err != nil {
			return 0, false, metaReadError("probing for meta", pos, err)
		}
		if m, valid := decodeMeta(buf[:]); valid {
			return uint64(m.pageSize), true, nil
		}
	}
	return 0, false, nil
}

func metaReadError(what string, off uint64, err error) error {
	return fmt.Errorf("%w: %s: %s at byte %d: %w", ErrReadFault, checkRead, what, off, err)
}

func pageReadError(id uint64, err error) error {
	return fmt.Errorf("%w: %s: page %d: %w", ErrReadFault, checkRead, id, err)
}

type rawMeta struct {
	pageSize                   uint32
	root, freelist, pgid, txid uint64
}

// readMetaAt decodes the meta page at off and keeps the bytes it read in
// read.
func readMetaAt(r io.ReaderAt, off uint64, read *metaRead) (rawMeta, bool, error) {
	buf := make([]byte, pageHeaderSize+metaSize)
	if err := readAt(r, buf, off); err != nil {
		return rawMeta{}, false, metaReadError("meta", off, err)
	}
	*read = metaRead{b: buf, off: off}
	m, ok := decodeMeta(buf)
	return m, ok, nil
}

// decodeMeta reads the meta in page and reports whether bbolt's Validate
// accepts it: its magic, version and FNV-64a checksum of the 56 bytes
// before the checksum.
func decodeMeta(page []byte) (rawMeta, bool) {
	b := page[pageHeaderSize : pageHeaderSize+metaSize]
	h := fnv.New64a()
	_, _ = h.Write(b[:56])
	if le.Uint32(b[0:]) != metaMagic || le.Uint32(b[4:]) != metaVersion || le.Uint64(b[56:]) != h.Sum64() {
		return rawMeta{}, false
	}
	return rawMeta{
		pageSize: le.Uint32(b[8:]), root: le.Uint64(b[16:]),
		freelist: le.Uint64(b[32:]), pgid: le.Uint64(b[40:]), txid: le.Uint64(b[48:]),
	}, true
}

// freelist is what the chosen meta's freelist page holds: the listed IDs,
// sorted (free and pending, which bbolt writes together), and the page's
// own span.
type freelist struct {
	ids         []uint64
	first, last uint64 // the freelist page's own span; first > last when there is none
}

// readFreelist checks the chosen meta's freelist page: its header names its
// own ID and the freelist type, its span lies past the meta pages and below
// the high-water mark, and every listed page lies past the meta pages,
// below the high-water mark and outside that span, listed once.
func readFreelist(r io.ReaderAt, m fileMeta) (freelist, error) {
	if m.freelist == noFreelist {
		return freelist{first: 1, last: 0}, nil
	}
	if m.freelist < 2 || m.freelist >= m.pgid {
		return freelist{}, invalidFile(checkFreelist, "meta names freelist page %d, high-water mark %d", m.freelist, m.pgid)
	}
	var hdr [pageHeaderSize + 8]byte
	at := m.freelist * m.pageSize
	if err := readAt(r, hdr[:], at); err != nil {
		return freelist{}, pageReadError(m.freelist, err)
	}
	if id := le.Uint64(hdr[0:]); id != m.freelist {
		return freelist{}, invalidFile(faultPageID, "freelist page %d names page %d", m.freelist, id)
	}
	if flags := le.Uint16(hdr[8:]); flags != freelistPageFlag {
		return freelist{}, invalidFile(checkFreelist, "freelist page %d has type flags %#x", m.freelist, flags)
	}
	overflow := uint64(le.Uint32(hdr[12:]))
	if overflow >= m.pgid-m.freelist {
		return freelist{}, invalidFile(checkFreelist, "freelist page %d overflows %d pages, past the high-water mark %d", m.freelist, overflow, m.pgid)
	}
	// A count of 0xFFFF moves the count into the first ID slot.
	first, count := uint64(0), uint64(le.Uint16(hdr[10:]))
	if count == 0xFFFF {
		first, count = 1, le.Uint64(hdr[pageHeaderSize:])
	}
	if slots := ((overflow+1)*m.pageSize - pageHeaderSize) / 8; first > slots || count > slots-first {
		return freelist{}, invalidFile(checkFreelist, "freelist page %d counts %d IDs, more than its pages hold", m.freelist, count)
	}
	raw := make([]byte, 8*count)
	if err := readAt(r, raw, at+pageHeaderSize+8*first); err != nil {
		return freelist{}, pageReadError(m.freelist, err)
	}
	fl := freelist{ids: make([]uint64, count), first: m.freelist, last: m.freelist + overflow}
	for i := range fl.ids {
		fl.ids[i] = le.Uint64(raw[8*i:])
	}
	slices.Sort(fl.ids)
	if err := fl.checkIDs(m.pgid); err != nil {
		return freelist{}, err
	}
	return fl, nil
}

// checkIDs requires every sorted listed page past the meta pages, below the
// high-water mark pgid and outside the freelist's own span, listed once.
func (fl freelist) checkIDs(pgid uint64) error {
	for i, id := range fl.ids {
		switch {
		case id < 2:
			return invalidFile(checkFreelist, "freelist lists meta page %d", id)
		case id >= pgid:
			return invalidFile(checkFreelist, "freelist lists page %d at or past the high-water mark %d", id, pgid)
		case id >= fl.first && id <= fl.last:
			return invalidFile(checkFreelist, "freelist lists its own page %d", id)
		case i > 0 && fl.ids[i-1] == id:
			return invalidFile(checkFreelist, "freelist lists page %d twice", id)
		}
	}
	return nil
}

// walkItem is one page the walk has still to check: a page by ID, or an
// inline bucket's page held in its parent's value.
type walkItem struct {
	inline []byte
	id     uint64
}

// walk checks every page reachable from the chosen meta: the root
// bucket's page, every branch and leaf below it, every sub-bucket's root
// or inline page and every page of each overflow span. It keeps one bit
// per page below the high-water mark, so it reads each page once and a
// cycle stops at the page it reaches again; bbolt trusts the freelist when
// it allocates, so a free or reserved page still referenced would be
// overwritten by the next commit.
func (c *checkedPages) walk(fl freelist) error {
	seen := make([]uint64, (c.meta.pgid+63)/64)
	stack := []walkItem{{id: c.meta.root}}
	for len(stack) > 0 {
		it := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		var err error
		if it.inline != nil {
			stack, err = checkInline(it.inline, stack)
		} else {
			stack, err = c.checkPage(it.id, fl, seen, stack)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// claim marks page id reached, refusing one past the high-water mark,
// reserved, free or reached before.
func (c *checkedPages) claim(id uint64, fl freelist, seen []uint64) error {
	switch {
	case id >= c.meta.pgid:
		return invalidFile(faultHighWater, "page %d, high-water mark %d", id, c.meta.pgid)
	case id < 2 || (id >= fl.first && id <= fl.last):
		return invalidFile(faultReserved, "page %d", id)
	}
	if _, free := slices.BinarySearch(fl.ids, id); free {
		return invalidFile(faultFreeReached, "page %d", id)
	}
	if seen[id/64]&(1<<(id%64)) != 0 {
		return invalidFile(faultTwice, "page %d", id)
	}
	seen[id/64] |= 1 << (id % 64)
	return nil
}

// checkPage checks the branch or leaf page id with its overflow span and
// pushes what its elements reach.
func (c *checkedPages) checkPage(id uint64, fl freelist, seen []uint64, stack []walkItem) ([]walkItem, error) {
	if err := c.claim(id, fl, seen); err != nil {
		return nil, err
	}
	var hdr [pageHeaderSize]byte
	if err := readAt(c.r, hdr[:], id*c.meta.pageSize); err != nil {
		return nil, pageReadError(id, err)
	}
	if got := le.Uint64(hdr[:]); got != id {
		return nil, invalidFile(faultPageID, "page %d names page %d", id, got)
	}
	flags := le.Uint16(hdr[8:])
	if flags != branchPageFlag && flags != leafPageFlag {
		return nil, invalidFile(faultPageType, "page %d has type flags %#x", id, flags)
	}
	overflow := uint64(le.Uint32(hdr[12:]))
	if overflow >= c.meta.pgid-id {
		return nil, invalidFile(faultHighWater, "page %d overflows %d pages, high-water mark %d", id, overflow, c.meta.pgid)
	}
	for q := id + 1; q <= id+overflow; q++ {
		if err := c.claim(q, fl, seen); err != nil {
			return nil, err
		}
	}
	page, err := c.readSpan(id, overflow)
	if err != nil {
		return nil, err
	}
	if flags == branchPageFlag {
		return branchChildren(id, page, stack)
	}
	return leafBuckets(page, stack, false)
}

func (c *checkedPages) readPage(id uint64) ([]byte, error) { return c.readSpan(id, 0) }

func (c *checkedPages) pageSize() int { return int(c.meta.pageSize) } //nolint:gosec // G115: a meta page records it in 32 bits, which an int holds on the 64-bit Linux this library targets

// readSpan reads page id and its overflow pages, which lie below the
// high-water mark and so inside the file.
func (c *checkedPages) readSpan(id, overflow uint64) ([]byte, error) {
	page := make([]byte, (overflow+1)*c.meta.pageSize)
	if err := readAt(c.r, page, id*c.meta.pageSize); err != nil {
		return nil, pageReadError(id, err)
	}
	return page, nil
}

// elementCount answers page's element count once its elements fit in it.
func elementCount(page []byte) (int, error) {
	n := int(le.Uint16(page[10:]))
	if pageHeaderSize+n*elementSize > len(page) {
		return 0, invalidFile(faultElement, "%d elements in %d bytes", n, len(page))
	}
	return n, nil
}

// span answers page[at+pos : at+pos+n] and moves next past it, or false when
// it leaves the page or does not begin at next. The engine writes the bytes
// of a page's elements one after the other behind its last element (bbolt
// v1.5.1 internal/common/inode.go, WriteInodeToPage), so a changed count,
// place or length refuses the page instead of hiding elements it holds. In
// an ordinary page's last element, a cut end of zeros or a longer length
// goes unseen.
func span(page []byte, at int, pos, n uint64, next *uint64) ([]byte, bool) {
	start := uint64(at) + pos //nolint:gosec // at is an element's offset inside page
	if start != *next || start > uint64(len(page)) || n > uint64(len(page))-start {
		return nil, false
	}
	*next = start + n
	return page[start : start+n], true
}

// zeros answers whether b holds only zeros. The engine writes a page from a
// zeroed buffer (bbolt v1.5.1 db.go allocate, tx.go write), so a byte behind
// a page's last element belongs to an element the page no longer lists whole.
// It compares b with itself one byte on: a call per byte slows every open.
func zeros(b []byte) bool {
	return len(b) == 0 || b[0] == 0 && bytes.Equal(b[1:], b[:len(b)-1])
}

// elementData is where the bytes of the first of a page's n elements begin.
func elementData(n int) uint64 { return pageHeaderSize + uint64(n)*elementSize } //nolint:gosec // G115: n is a page's 16-bit element count

// branchChildren pushes every child of the branch page id. A branch with
// no elements is refused, because bbolt's cursor reads its first element
// without checking the count (v1.5.1 cursor.go goToFirstElementOnTheStack).
func branchChildren(id uint64, page []byte, stack []walkItem) ([]walkItem, error) {
	n, err := elementCount(page)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, invalidFile(faultElement, "branch page %d has no elements", id)
	}
	next := elementData(n)
	for i := range n {
		at := pageHeaderSize + i*elementSize
		if _, ok := span(page, at, uint64(le.Uint32(page[at:])), uint64(le.Uint32(page[at+4:])), &next); !ok {
			return nil, invalidFile(faultElement, "page %d element %d", id, i)
		}
		stack = append(stack, walkItem{id: le.Uint64(page[at+8:])})
	}
	if !zeros(page[next:]) {
		return nil, invalidFile(faultElement, "branch page %d holds data behind its last element", id)
	}
	return stack, nil
}

// leafElement is one element of a checked leaf page.
type leafElement struct {
	key, value []byte
	flags      uint32
}

// leafElements answers page's elements once each lies inside it with only
// zeros behind the last. An inline page's keys are strictly increasing too,
// and its last element ends it, since the engine cuts the page to its size
// (bbolt v1.5.1 bucket.go, write).
func leafElements(page []byte, inline bool) ([]leafElement, error) {
	n, err := elementCount(page)
	if err != nil {
		return nil, err
	}
	elems := make([]leafElement, n)
	next := elementData(n)
	for i := range elems {
		at := pageHeaderSize + i*elementSize
		pos, ksize, vsize := uint64(le.Uint32(page[at+4:])), uint64(le.Uint32(page[at+8:])), uint64(le.Uint32(page[at+12:]))
		kv, ok := span(page, at, pos, ksize+vsize, &next)
		if !ok {
			return nil, invalidFile(faultElement, "leaf element %d", i)
		}
		elems[i] = leafElement{key: kv[:ksize], value: kv[ksize:], flags: le.Uint32(page[at:])}
		if inline && i > 0 && bytes.Compare(elems[i-1].key, elems[i].key) >= 0 {
			return nil, invalidFile(faultKeyOrder, "inline page keys %d and %d", i-1, i)
		}
	}
	if !zeros(page[next:]) || (inline && next != uint64(len(page))) {
		return nil, invalidFile(faultElement, "a leaf page of %d elements holds data behind the last", n)
	}
	return elems, nil
}

// leafBuckets pushes the root page or inline page of every sub-bucket
// element of the leaf page.
func leafBuckets(page []byte, stack []walkItem, inline bool) ([]walkItem, error) {
	elems, err := leafElements(page, inline)
	if err != nil {
		return nil, err
	}
	for i, e := range elems {
		if e.flags&bucketLeafFlag == 0 {
			continue
		}
		if len(e.value) < bucketHeaderSize {
			return nil, invalidFile(faultElement, "bucket element %d holds %d bytes", i, len(e.value))
		}
		if root := le.Uint64(e.value); root != 0 {
			stack = append(stack, walkItem{id: root})
		} else {
			stack = append(stack, walkItem{inline: e.value[bucketHeaderSize:]})
		}
	}
	return stack, nil
}

// checkInline checks an inline bucket's page as a leaf page held in its
// parent's value, which bbolt's own check skips: its header and elements
// inside the value, its keys strictly increasing.
func checkInline(page []byte, stack []walkItem) ([]walkItem, error) {
	if len(page) < pageHeaderSize {
		return nil, invalidFile(faultElement, "inline page of %d bytes", len(page))
	}
	if flags := le.Uint16(page[8:]); flags != leafPageFlag {
		return nil, invalidFile(faultPageType, "inline page has type flags %#x", flags)
	}
	return leafBuckets(page, stack, true)
}

// layout answers the library bucket's layout record, read through the
// checked pages; ok is false when the file has no library bucket or no
// such record.
func (c *checkedPages) layout() (value []byte, ok bool, err error) {
	flags, lib, ok, err := c.find(c.meta.root, nil, libraryBucket)
	if err != nil || !ok || flags&bucketLeafFlag == 0 {
		return nil, false, err
	}
	flags, v, ok, err := c.find(le.Uint64(lib), lib[bucketHeaderSize:], layoutKeyName)
	if err != nil || !ok || flags&bucketLeafFlag != 0 {
		return nil, false, err
	}
	return slices.Clone(v), true, nil
}

// find looks key up in the bucket whose root is root, or whose inline page
// is inline when root is 0, descending its branch pages as bbolt's cursor
// does. The walk has checked every page it reads.
func (c *checkedPages) find(root uint64, inline, key []byte) (flags uint32, value []byte, found bool, err error) {
	page := inline
	for root != 0 {
		if page, err = c.readPage(root); err != nil {
			return 0, nil, false, err
		}
		if overflow := uint64(le.Uint32(page[12:])); overflow > 0 {
			if page, err = c.readSpan(root, overflow); err != nil {
				return 0, nil, false, err
			}
		}
		if le.Uint16(page[8:]) == leafPageFlag {
			break
		}
		var ok bool
		if root, ok = branchChild(page, key); !ok {
			return 0, nil, false, nil
		}
	}
	elems, err := leafElements(page, false)
	if err != nil {
		return 0, nil, false, err
	}
	i, ok := slices.BinarySearchFunc(elems, key, func(e leafElement, k []byte) int { return bytes.Compare(e.key, k) })
	if !ok {
		return 0, nil, false, nil
	}
	return elems[i].flags, elems[i].value, true, nil
}

// branchChild answers the child of a checked branch page that holds key:
// the last element whose key is at most key, else the first; ok is false
// for a branch with no elements.
func branchChild(page, key []byte) (child uint64, ok bool) {
	n := int(le.Uint16(page[10:]))
	if n == 0 {
		return 0, false
	}
	child = le.Uint64(page[pageHeaderSize+8:])
	next := elementData(n)
	for i := range n {
		at := pageHeaderSize + i*elementSize
		k, _ := span(page, at, uint64(le.Uint32(page[at:])), uint64(le.Uint32(page[at+4:])), &next)
		if bytes.Compare(k, key) > 0 {
			break
		}
		child = le.Uint64(page[at+8:])
	}
	return child, true
}
