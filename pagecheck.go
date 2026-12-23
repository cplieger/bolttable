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
// https://github.com/etcd-io/bbolt/tree/v1.5.1/internal/common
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

type fileMeta struct {
	pageSize, root, freelist, pgid uint64
}

// Keep the validation reader for layout lookups. Retain both raw meta
// reads, even an invalid one, so durableMeta can sync what was checked.
type checkedPages struct {
	r     io.ReaderAt
	metas [2]metaRead
	meta  fileMeta
}

type metaRead struct {
	b   []byte
	off uint64
}

// Validate through ReaderAt so truncated reads can return errors
// before bbolt touches mapped pages.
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

// Callers bound the read before converting off to int64.
// Pass read errors through free for path projection.
func readAt(r io.ReaderAt, buf []byte, off uint64) error {
	_, err := r.ReadAt(buf, int64(off)) //nolint:gosec // off lies inside the file, whose size fits an int64
	return free(err)
}

// Use the same meta choice as bbolt v1.5.1 (DB.meta). Reject either read
// failure because the engine rereads both pages after validation.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go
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

// Follow bbolt v1.5.1's probe offsets (DB.getPageSize). Skip the host
// page-size fallback so a file without valid meta is refused.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go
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

func readMetaAt(r io.ReaderAt, off uint64, read *metaRead) (rawMeta, bool, error) {
	buf := make([]byte, pageHeaderSize+metaSize)
	if err := readAt(r, buf, off); err != nil {
		return rawMeta{}, false, metaReadError("meta", off, err)
	}
	*read = metaRead{b: buf, off: off}
	m, ok := decodeMeta(buf)
	return m, ok, nil
}

// Match bbolt v1.5.1 meta validation (Meta.Validate) so page checks use
// the same validity criteria as the engine.
// https://github.com/etcd-io/bbolt/blob/v1.5.1/internal/common/meta.go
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

// The stored freelist includes free and pending IDs. Keep ids sorted
// for duplicate detection in checkIDs and binary search in claim.
type freelist struct {
	ids         []uint64
	first, last uint64 // inclusive span, empty when first > last
}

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

// An inline work item carries the parent's value because the inline page
// has no standalone page ID.
type walkItem struct {
	inline []byte
	id     uint64
}

// Reject live pages on the freelist because bbolt can allocate them.
// Reject overlaps with reserved pages and claim overflow pages too
// so repeated claims catch cycles and overlapping spans.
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

func elementCount(page []byte) (int, error) {
	n := int(le.Uint16(page[10:]))
	if pageHeaderSize+n*elementSize > len(page) {
		return 0, invalidFile(faultElement, "%d elements in %d bytes", n, len(page))
	}
	return n, nil
}

func span(page []byte, at int, pos, n uint64) ([]byte, bool) {
	start := uint64(at) + pos //nolint:gosec // at is an element's offset inside page
	if start > uint64(len(page)) || n > uint64(len(page))-start {
		return nil, false
	}
	return page[start : start+n], true
}

// Reject an empty branch because bbolt v1.5.1's cursor assumes a first
// element (Cursor.goToFirstElementOnTheStack).
// https://github.com/etcd-io/bbolt/blob/v1.5.1/cursor.go
func branchChildren(id uint64, page []byte, stack []walkItem) ([]walkItem, error) {
	n, err := elementCount(page)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, invalidFile(faultElement, "branch page %d has no elements", id)
	}
	for i := range n {
		at := pageHeaderSize + i*elementSize
		if _, ok := span(page, at, uint64(le.Uint32(page[at:])), uint64(le.Uint32(page[at+4:]))); !ok {
			return nil, invalidFile(faultElement, "page %d element %d", id, i)
		}
		stack = append(stack, walkItem{id: le.Uint64(page[at+8:])})
	}
	return stack, nil
}

type leafElement struct {
	key, value []byte
	flags      uint32
}

func leafElements(page []byte, ordered bool) ([]leafElement, error) {
	n, err := elementCount(page)
	if err != nil {
		return nil, err
	}
	elems := make([]leafElement, n)
	for i := range elems {
		at := pageHeaderSize + i*elementSize
		pos, ksize, vsize := uint64(le.Uint32(page[at+4:])), uint64(le.Uint32(page[at+8:])), uint64(le.Uint32(page[at+12:]))
		kv, ok := span(page, at, pos, ksize+vsize)
		if !ok {
			return nil, invalidFile(faultElement, "leaf element %d", i)
		}
		elems[i] = leafElement{key: kv[:ksize], value: kv[ksize:], flags: le.Uint32(page[at:])}
		if ordered && i > 0 && bytes.Compare(elems[i-1].key, elems[i].key) >= 0 {
			return nil, invalidFile(faultKeyOrder, "inline page keys %d and %d", i-1, i)
		}
	}
	return elems, nil
}

func leafBuckets(page []byte, stack []walkItem, ordered bool) ([]walkItem, error) {
	elems, err := leafElements(page, ordered)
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

// Validate inline leaves here because bbolt v1.5.1's Tx.Check skips them.
func checkInline(page []byte, stack []walkItem) ([]walkItem, error) {
	if len(page) < pageHeaderSize {
		return nil, invalidFile(faultElement, "inline page of %d bytes", len(page))
	}
	if flags := le.Uint16(page[8:]); flags != leafPageFlag {
		return nil, invalidFile(faultPageType, "inline page has type flags %#x", flags)
	}
	return leafBuckets(page, stack, true)
}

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

// Look up keys after walk on the same file contents. Branch and
// overflow reads rely on the earlier bounds checks.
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

func branchChild(page, key []byte) (child uint64, ok bool) {
	n := int(le.Uint16(page[10:]))
	if n == 0 {
		return 0, false
	}
	child = le.Uint64(page[pageHeaderSize+8:])
	for i := range n {
		at := pageHeaderSize + i*elementSize
		k, _ := span(page, at, uint64(le.Uint32(page[at:])), uint64(le.Uint32(page[at+4:])))
		if bytes.Compare(k, key) > 0 {
			break
		}
		child = le.Uint64(page[at+8:])
	}
	return child, true
}
