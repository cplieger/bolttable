package bolttable

import (
	"encoding/binary"
	"time"

	"go.etcd.io/bbolt"
)

// Generation identifies one incarnation of a table's rows. It is opaque:
// compare two values for equality only, and store or send it as its 24
// bytes. Its first 16 bytes are the open's epoch (DB.Epoch), which every
// open draws anew; its last 8 are the table generation, which changes
// when the table is cleared or, in R4, converted. The zero Generation is
// never a table's.
type Generation [24]byte

// ClearReason says why a table was cleared.
type ClearReason string

// The reasons a journal entry records.
const (
	ClearCodec            ClearReason = "codec"             // a key or value codec differed
	ClearDescriptorFormat ClearReason = "descriptor-format" // the stored descriptor format was unknown
	ClearMemberKind       ClearReason = "member-kind"       // a member changed kind under one revision
	ClearDescriptor       ClearReason = "descriptor"        // the decode pass found a stored member a rewrite would not keep, or a decode error
	ClearCascade          ClearReason = "cascade"           // reached as a cascade child of a cleared table
	ClearGrouped          ClearReason = "group"             // reached through a ClearGroup
	ClearConstraint       ClearReason = "constraint"        // a constraint differed on a clearable table
	ClearRequested        ClearReason = "requested"         // named by Tx.Clear
	ClearLeftOut          ClearReason = "left-out"          // its namespace was left out of the copy the file was restored from (CopyOptions.LeaveOut); At is the copy's Taken
)

// JournalEntry is one table clear the app has not acknowledged.
type JournalEntry struct {
	// At is the clear's time: the clearing transaction's bound Op.Now for
	// Tx.Clear, and for an open's clear one clock reading taken at its
	// commit point. ClearLeftOut's is the copy's Taken.
	At        time.Time
	Namespace string // namespace ID of the table at the clear
	Table     string // table ID
	Reason    ClearReason
	// Cause is the table ID whose own reason started the clear, for
	// ClearCascade and ClearGrouped; empty otherwise.
	Cause string
	// Findings are the typed findings that made the table a clear
	// candidate, every trigger's (codec, descriptor-format, member-kind,
	// constraint or descriptor), with the finding of its own conversion
	// that did not run. Each holds its Declaration, the path or selector it
	// names, in SchemaGolden's form, printed from descriptor segments only,
	// and up to 8 keyed fingerprints in Keys. A callback finding holds no
	// error text. Empty for ClearRequested, ClearCascade, ClearGrouped and
	// ClearLeftOut.
	Findings []Finding
	// Generation is this open's epoch (DB.Epoch, its first 16 bytes)
	// with the table generation the clear committed (its last 8). The
	// journal stores only the table half, so each open reads the same
	// entry with its own epoch. Pass it unchanged to AckClear in this
	// open.
	Generation Generation
}

// journalBucket is the reset journal in the library bucket: one key per
// pending entry, the namespace ID, a zero byte, the table ID, a zero byte
// and the 8-byte table generation (2.13, "On-disk layout").
var journalBucket = []byte("journal")

// journalKey is the entry key of table id of namespace ns at table
// generation gen.
func journalKey(ns, id string, gen uint64) []byte {
	b := append(append(append([]byte(ns), 0), id...), 0)
	return binary.BigEndian.AppendUint64(b, gen)
}

// encodeJournalValue is an entry's stored value: the reason, the cause,
// the findings each as its reason, declaration and keys, then At as Unix
// nanoseconds.
func encodeJournalValue(reason ClearReason, cause string, findings []Finding, at time.Time) []byte {
	b := appendString(appendString(nil, string(reason)), cause)
	b = appendCount(b, len(findings))
	for _, f := range findings {
		b = appendString(appendString(b, string(f.Reason)), f.Declaration)
		b = appendCount(b, len(f.Keys))
		for _, k := range f.Keys {
			b = appendString(b, k)
		}
	}
	return binary.BigEndian.AppendUint64(b, uint64(at.UnixNano())) //nolint:gosec // G115: a clock reading after 1970
}

// writeJournal writes one entry per cleared table of p, each at p's
// raised generation and one clock reading, into lib's journal.
func (p *plan) writeJournal(lib *bbolt.Bucket) error {
	if len(p.cleared) == 0 {
		return nil
	}
	j, err := lib.CreateBucketIfNotExists(journalBucket)
	if err != nil {
		return engineFault("create the reset journal", err)
	}
	p.at = time.Now()
	for _, ct := range p.cleared {
		v := encodeJournalValue(ct.reason, ct.cause, ct.findings, p.at)
		if err := j.Put(journalKey(ct.d.ns.id, ct.d.id, p.generation), v); err != nil {
			return engineFault("write a journal entry", err)
		}
	}
	return nil
}
