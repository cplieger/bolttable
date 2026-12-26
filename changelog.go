package bolttable

import (
	"encoding/binary"
	"fmt"

	"go.etcd.io/bbolt"
)

// Change is one committed revision as OnCommit and Since give it. An app
// commit has Subjects and Marks and a nil Reserved; a reserved change has
// Reserved set and no Subjects or Marks. Since never returns a reserved
// change: it answers Full across a reserved mark, and a gap is never
// logged. Its slices are copies.
type Change struct {
	Reserved *Reserved
	Subjects []Subject
	Marks    []string
	Rev      uint64
	// Epoch is DB.Epoch() of the open that committed the change. Every
	// delivered Change carries it, gap and reserved changes included; a
	// Change read back by Since carries the zero value, because the log
	// stores no epoch.
	Epoch [16]byte
}

// ReservedKind says which library event a reserved change records.
type ReservedKind uint8

const (
	// ReservedMark records that the library removed or rewrote rows
	// outside app commits (a clear, Silent turned off; later a conversion or a
	// retirement), or Verify's repair changed what an index, counter or
	// grouped counter answers. It is logged at its own revision.
	ReservedMark ReservedKind = iota + 1
	// ReservedGap records that the revisions Rev to Through are logged
	// app commits whose OnCommit never ran, because their commit's outcome was
	// unknown. It is delivered through OnCommit only and never logged;
	// Since returns those revisions as the app commits they are.
	ReservedGap
)

// Reserved describes a reserved change.
type Reserved struct {
	Kind ReservedKind
	// Through is a gap's last revision (Rev is its first); 0 for a mark.
	Through uint64
}

// The change log's records in the library bucket: the head record and
// the log bucket, one entry per revision under its 8-byte big-endian key.
var (
	headKeyName = []byte("head")
	logBucket   = []byte("log")
)

// revLimit bounds every stored revision: a revision stays below 2^63.
const revLimit = 1 << 63

// head is the head record: the newest committed revision and the newest
// reserved-mark revision ever recorded, 0 for none.
type head struct{ rev, lastMark uint64 }

// readHead reads the head record of tx, zero when absent; a record that
// is not 16 bytes, at or above 2^63, or whose lastmark is above its head
// is damaged.
func readHead(tx *bbolt.Tx) (head, error) {
	b := tx.Bucket(libraryBucket).Get(headKeyName)
	if b == nil {
		return head{}, nil
	}
	if len(b) != 16 {
		return head{}, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	h := head{rev: binary.BigEndian.Uint64(b), lastMark: binary.BigEndian.Uint64(b[8:])}
	if h.rev >= revLimit || h.lastMark > h.rev {
		return head{}, &CorruptError{Namespace: libraryName, What: CorruptRecord}
	}
	return h, nil
}

// reserve answers the revision after the last one p reserved, reading the
// head once per physical transaction.
func (p *physical) reserve() (uint64, error) {
	if !p.headRead {
		var h head
		if err := guardFault("change log head", func() (err error) { h, err = readHead(p.tx); return err }); err != nil {
			return 0, err
		}
		p.head, p.headRead = h, true
	}
	if p.head.rev+1 >= revLimit {
		return 0, fmt.Errorf("%w: the change log's next revision would reach 2^63", ErrSequenceExhausted)
	}
	return p.head.rev + 1, nil
}

// logChange writes c's kind-0 entry, moves the head to c.Rev and runs
// the commit's trim.
func (p *physical) logChange(c *Change) error {
	return guardFault("change log", func() error {
		lib := p.tx.Bucket(libraryBucket)
		lb, err := lib.CreateBucketIfNotExists(logBucket)
		if err != nil {
			return engineFault("create the change log", err)
		}
		if err := lb.Put(revKey(c.Rev), encodeEntry(c)); err != nil {
			return engineFault("write a change-log entry", err)
		}
		b := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(make([]byte, 0, 16), c.Rev), p.head.lastMark)
		if err := lib.Put(headKeyName, b); err != nil {
			return engineFault("write the head record", err)
		}
		p.writes += 2
		p.head.rev = c.Rev
		return p.trimFirst(lb, c.Rev)
	})
}

// trimFirst is the commit's trim after p logged rev: the first stored
// entry goes when it is at or below rev − keep, so one logged revision
// deletes at most one entry and the log stays contiguous from its first
// key, whatever retention an earlier open kept. An entry the deletion left
// (keyLeft) is recorded as damage of the log and never fails the commit,
// whose rows it does not touch.
func (p *physical) trimFirst(lb *bbolt.Bucket, rev uint64) error {
	if rev <= p.keep {
		return nil
	}
	c := lb.Cursor()
	first, ok := keyRev(firstKey(c))
	if !ok || first > rev-p.keep {
		return nil
	}
	if err := c.Delete(); err != nil {
		return engineFault("trim the change log", err)
	}
	if keyLeft(revKey(first), firstKey(c)) != nil {
		p.damage.record(first)
		return nil
	}
	p.writes++
	return nil
}

// The log entry kinds: an app commit and a reserved mark.
const (
	entryCommit byte = 0
	entryMark   byte = 1
)

// encodeEntry is an app commit's log entry: kind 0, then the subject
// count and the subjects, then the mark count and the marks, each count
// an unsigned varint and each item length-delimited by one.
func encodeEntry(c *Change) []byte {
	b := binary.AppendUvarint([]byte{entryCommit}, uint64(len(c.Subjects)))
	for _, s := range c.Subjects {
		b = append(binary.AppendUvarint(b, uint64(len(s))), s...)
	}
	b = binary.AppendUvarint(b, uint64(len(c.Marks)))
	for _, m := range c.Marks {
		b = append(binary.AppendUvarint(b, uint64(len(m))), m...)
	}
	return b
}

// checkSubject applies the subject rules against s: the prefix of a
// declared non-silent table, then 1 byte to the engine's key limit.
func (s *Schema) checkSubject(sub Subject) error {
	if len(sub) == 0 {
		return fmt.Errorf("%w: an empty subject", ErrMisuse)
	}
	d, ok := s.prefixes[sub[0]]
	switch {
	case !ok:
		return fmt.Errorf("%w: a subject whose prefix 0x%02x names no declared table", ErrMisuse, sub[0])
	case d.silent:
		return fmt.Errorf("%w: a subject of Silent table %s", ErrMisuse, d.qualified())
	case len(sub) < 2:
		return fmt.Errorf("%w: a subject of table %s with no key", ErrMisuse, d.qualified())
	case len(sub)-1 > bbolt.MaxKeySize:
		return fmt.Errorf("%w: a subject of table %s whose key is over %d bytes", ErrMisuse, d.qualified(), bbolt.MaxKeySize)
	}
	return nil
}

// logMark writes a reserved mark's kind-1 entry at the next revision D,
// moves the head to (D, D) and runs the commit's trim.
func (p *physical) logMark() error {
	rev, err := p.reserve()
	if err != nil {
		return err
	}
	lb, err := p.tx.Bucket(libraryBucket).CreateBucketIfNotExists(logBucket)
	if err != nil {
		return engineFault("create the change log", err)
	}
	key := binary.BigEndian.AppendUint64(nil, rev)
	if err := lb.Put(key, []byte{entryMark}); err != nil {
		return engineFault("write a change-log entry", err)
	}
	if err := p.tx.Bucket(libraryBucket).Put(headKeyName, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(make([]byte, 0, 16), rev), rev)); err != nil {
		return engineFault("write the head record", err)
	}
	p.writes += 2
	p.head = head{rev: rev, lastMark: rev}
	return p.trimFirst(lb, rev)
}
