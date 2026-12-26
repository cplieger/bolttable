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
// *CorruptError (CorruptRecord) when the head record is damaged.
func (r *ReadTx) Rev() (uint64, error) {
	if !r.state.enter() {
		return 0, ErrTxDone
	}
	defer r.state.exit()
	h, err := engineRead(r, fileRead("ReadTx.Rev"), func() (head, error) { return checkedHead(r.tx) })
	return h.rev, err
}

// Since returns at most limit changes with Rev above after, in revision
// order. It answers Full when after is above the head, when after is
// below the first retained revision minus one, when a reserved mark lies
// above after, and when the log is damaged in the range (a hole or an
// entry that does not decode). limit below 1 answers ErrMisuse. To read
// on, call again with after set to the last returned Rev; pages read in
// one transaction agree.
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
	a, err := engineRead(r, fileRead("ReadTx.Since"), func() (answer, error) {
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

// readSince is Since's read of tx, answering the page and, when the read
// met log damage, its revision with a Full page.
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
		// No entry is stored, so the log answers from head + 1, above after.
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

// firstKey answers c's first key, nil for an empty bucket.
func firstKey(c *bbolt.Cursor) []byte {
	k, _ := c.First()
	return k
}

// revKey is rev's log key, 8 bytes big-endian.
func revKey(rev uint64) []byte { return binary.BigEndian.AppendUint64(nil, rev) }

// keyRev answers the revision a log key names; false for a key that is
// not 8 bytes, which no revision names.
func keyRev(k []byte) (uint64, bool) {
	if len(k) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(k), true
}

// checkedHead reads the head record of tx and checks it against the log:
// a head below the log's last stored key, or a lastmark at or above the
// first stored key naming an entry that is not a kind-1 mark, is a
// damaged head record, so no commit allocates a revision over a stored
// entry.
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
		return head{}, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	if first, ok := keyRev(firstKey(c)); ok && h.lastMark != 0 && h.lastMark >= first {
		if v := lb.Get(revKey(h.lastMark)); v != nil && !bytes.Equal(v, []byte{entryMark}) {
			return head{}, &CorruptError{Namespace: libraryName, What: CorruptRecord}
		}
	}
	return h, nil
}

// lastKey answers c's last key, nil for an empty bucket.
func lastKey(c *bbolt.Cursor) []byte {
	k, _ := c.Last()
	return k
}

// decodeEntry decodes an app commit's log entry into a Change whose
// slices are copies; false for an entry that does not decode, which a
// reserved mark's kind-1 entry, read where no lastmark covers it, is too.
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

// record keeps and logs rev unless a damaged revision was already
// recorded; a nil d, a transaction outside an open's reads, records
// nothing. rev is never 0, the head of an empty log.
func (d *logDamage) record(rev uint64) {
	if d == nil || !d.first.CompareAndSwap(0, rev) {
		return
	}
	eventChangelogDamaged.log(d.logger, strconv.FormatUint(rev, 10))
}
