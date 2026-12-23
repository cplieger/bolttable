package bolttable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"

	"go.etcd.io/bbolt"
)

// ChangePage is one page of the change log.
type ChangePage struct {
	// Changes are in revision order, the first at after+1 and each one
	// after the previous; empty, never nil, unless Full.
	Changes []Change
	// Full reports that the log cannot answer from after and the reader
	// must re-read everything it derived from the store. Changes is then
	// nil and More false.
	Full bool
	// More reports that changes follow the last one returned.
	More bool
}

// Rev returns the head revision: the newest committed one, 0 in a new
// file. It answers ErrTxDone after the transaction ended and a
// *CorruptError (CorruptRecord, Record LibraryHead) when the head record
// is damaged.
func (r *ReadTx) Rev() (uint64, error) {
	if !r.state.enter() {
		return 0, ErrTxDone
	}
	defer r.state.exit()
	h, err := engineRead(func() (head, error) { return checkedHead(r.tx) })
	return h.rev, err
}

// Since returns at most limit changes with Rev above after, in revision
// order. It answers Full when after is above the head, when after is
// below the first retained revision minus one, when a reserved mark lies
// above after, and when the log is damaged in the range (a hole or an
// entry that does not decode). limit below 1 answers ErrMisuse. To read
// on, call again with after set to the last returned Rev; pages read in
// one transaction agree. With a positive limit, Since reports head damage
// as documented by [ReadTx.Rev].
func (r *ReadTx) Since(after uint64, limit int) (ChangePage, error) {
	if !r.state.enter() {
		return ChangePage{}, ErrTxDone
	}
	defer r.state.exit()
	if limit < 1 {
		return ChangePage{}, fmt.Errorf("%w: Since with a limit of %d, below 1", ErrMisuse, limit)
	}
	type answer struct {
		page    ChangePage
		damaged uint64 // the damaged revision the read met, 0 for none
	}
	a, err := engineRead(func() (answer, error) {
		p, damaged, err := readSince(r.tx, after, limit)
		return answer{p, damaged}, err
	})
	if err != nil {
		return ChangePage{}, err
	}
	if a.damaged != 0 {
		r.damage.record(a.damaged)
	}
	return a.page, nil
}

// The second result keeps ordinary retention misses out of the damage log.
func readSince(tx *bbolt.Tx, after uint64, limit int) (ChangePage, uint64, error) {
	full := ChangePage{Full: true}
	h, err := checkedHead(tx)
	switch {
	case err != nil:
		return ChangePage{}, 0, err
	case after > h.rev:
		return full, 0, nil
	case after == h.rev:
		return ChangePage{Changes: []Change{}}, 0, nil
	case h.lastMark > after:
		return full, 0, nil
	}
	lb := tx.Bucket(libraryBucket).Bucket(logBucket)
	if lb == nil {
		return full, 0, nil
	}
	c := lb.Cursor()
	if first, ok := keyRev(firstKey(c)); !ok || after+1 < first {
		return full, 0, nil
	}
	changes := []Change{}
	want := after + 1
	k, v := c.Seek(revKey(want))
	for ; want <= h.rev && len(changes) < limit; want++ {
		got, ok := keyRev(k)
		if !ok || got != want {
			return full, want, nil
		}
		ch, ok := decodeEntry(v)
		if !ok {
			return full, want, nil
		}
		ch.Rev = want
		changes = append(changes, ch)
		k, v = c.Next()
	}
	return ChangePage{Changes: changes, More: want <= h.rev}, 0, nil
}

func firstKey(c *bbolt.Cursor) []byte {
	k, _ := c.First()
	return k
}

func revKey(rev uint64) []byte { return binary.BigEndian.AppendUint64(nil, rev) }

func keyRev(k []byte) (uint64, bool) {
	if len(k) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(k), true
}

// A low head at open could let reserve reuse a stored revision.
// A retained app entry at lastMark can make Since request a full reload
// across an ordinary commit.
func checkedHead(tx *bbolt.Tx) (head, error) {
	h, err := readHead(tx)
	if err != nil {
		return head{}, err
	}
	lb := tx.Bucket(libraryBucket).Bucket(logBucket)
	if lb == nil {
		return h, nil
	}
	c := lb.Cursor()
	if last, ok := keyRev(lastKey(c)); ok && last > h.rev {
		return head{}, headFault()
	}
	if first, ok := keyRev(firstKey(c)); ok && h.lastMark != 0 && h.lastMark >= first {
		if v := lb.Get(revKey(h.lastMark)); v != nil && !bytes.Equal(v, []byte{entryMark}) {
			return head{}, headFault()
		}
	}
	return h, nil
}

func lastKey(c *bbolt.Cursor) []byte {
	k, _ := c.Last()
	return k
}

// Since decodes only above lastMark, where a reserved mark is damage.
// Copy the payload so a Change can outlive the transaction.
func decodeEntry(b []byte) (Change, bool) {
	if len(b) == 0 || b[0] != entryCommit {
		return Change{}, false
	}
	r := byteReader{b: b[1:]}
	c := Change{Subjects: make([]Subject, r.count())}
	for i := range c.Subjects {
		c.Subjects[i] = r.bytes()
	}
	c.Marks = make([]string, r.count())
	for i := range c.Marks {
		c.Marks[i] = r.str()
	}
	return c, r.end()
}

// logDamage is an open's record of the change-log damage its reads met:
// the first damaged revision, 0 for none, logged once.
type logDamage struct {
	logger *slog.Logger
	first  atomic.Uint64
}

// Revision zero leaves first unset, so recording it would let later reads
// log damage again.
func (d *logDamage) record(rev uint64) {
	if d == nil || !d.first.CompareAndSwap(0, rev) {
		return
	}
	eventChangelogDamaged.log(d.logger, strconv.FormatUint(rev, 10))
}
