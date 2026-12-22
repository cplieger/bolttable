package bolttable

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.etcd.io/bbolt"
)

// Generation identifies one incarnation of a table's rows. It is opaque:
// compare two values for equality only, and store or send it as its 24
// bytes. Its first 16 bytes are the open's epoch (DB.Epoch), which every
// open draws anew; its last 8 are the table generation, which changes
// when the table is cleared. The zero Generation is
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

var journalReasons = []ClearReason{
	ClearCodec, ClearDescriptorFormat, ClearMemberKind, ClearDescriptor, ClearCascade,
	ClearGrouped, ClearConstraint, ClearRequested, ClearLeftOut,
}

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
	// Findings are the clear triggers that made the table a candidate, in
	// the order codec, descriptor-format, member-kind, constraint,
	// reserved, descriptor, then by what each names before a name reads
	// [*]; the first gives Reason, ClearConstraint for a reserved one. Each
	// Declaration names what the reading build declares at that place, [*]
	// or a member's fingerprint elsewhere, and reads [*] for an entry an
	// earlier tag wrote. Keys holds up to 8 row fingerprints. Empty for
	// ClearRequested, ClearCascade, ClearGrouped and ClearLeftOut.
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
// and the 8-byte table generation.
var journalBucket = []byte("journal")

// journalKey is the entry key of table id of namespace ns at table
// generation gen.
func journalKey(ns, id string, gen uint64) []byte {
	b := append(append(append([]byte(ns), 0), id...), 0)
	return binary.BigEndian.AppendUint64(b, gen)
}

// journalFormat leads a journal value whose findings are stored as
// pieces. A value an earlier tag wrote starts with its reason's length,
// under 0x80, and holds each finding's printed declaration.
const journalFormat = 0x80

// encodeJournalValue is an entry's stored value: journalFormat, the
// reason, the cause, the findings each as its reason, its pieces as
// stored under fp (piece.raw) and its keys, then At as Unix nanoseconds.
func encodeJournalValue(reason ClearReason, cause string, findings []finding, at time.Time, fp func([]byte) string) []byte {
	b := appendString(appendString([]byte{journalFormat}, string(reason)), cause)
	b = appendCount(b, len(findings))
	for _, f := range findings {
		b = appendCount(appendString(b, string(f.reason)), len(f.decl))
		for i := range f.decl {
			p := f.decl[i].stored(fp)
			b = p.raw(b)
		}
		b = appendCount(b, len(f.keys))
		for _, k := range f.keys {
			b = appendString(b, k)
		}
	}
	return binary.BigEndian.AppendUint64(b, uint64(at.UnixNano()))
}

// writeJournal writes one entry per cleared table of p, each at p's
// raised generation and At, into lib's journal.
func (p *plan) writeJournal(lib *bbolt.Bucket) error {
	if len(p.cleared) == 0 {
		return nil
	}
	j, err := lib.CreateBucketIfNotExists(journalBucket)
	if err != nil {
		return engineFault("create the reset journal", err)
	}
	var key fingerprintKey
	copy(key[:], lib.Get(fpKeyName))
	for _, ct := range p.cleared {
		v := encodeJournalValue(ct.reason, ct.cause, ct.findings, p.at, key.of)
		if err := j.Put(journalKey(ct.d.ns.id, ct.d.id, p.generation), v); err != nil {
			return engineFault("write a journal entry", err)
		}
	}
	return nil
}

// journalFault is the journal entry at key k that does not split, its key
// fingerprinted under fp.
func journalFault(fp *fingerprintKey, k []byte) *CorruptError {
	return &CorruptError{Namespace: libraryName, Record: LibraryJournal, Key: fp.of(k), What: CorruptRecord}
}

// journalEntries reads every entry of tx's journal in key order, each
// Generation carrying epoch, its findings named as the build s reads
// them.
func journalEntries(tx *bbolt.Tx, s *Schema, epoch [16]byte) ([]JournalEntry, error) {
	j := tx.Bucket(libraryBucket).Bucket(journalBucket)
	if j == nil {
		return nil, nil
	}
	names := &renderer{s: s, key: fileKey(tx), keyed: true}
	var out []JournalEntry
	c := j.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		e, ok := decodeJournalEntry(k, v, names)
		if !ok {
			return nil, journalFault(&names.key, k)
		}
		copy(e.Generation[:16], epoch[:])
		out = append(out, e)
	}
	return out, nil
}

// decodeJournalEntry splits key k and value v, leaving the epoch half of
// Generation zero, each finding published by names. A value of the
// earlier layout reads each Declaration [*]; one whose first byte is
// 0x80 or more and not journalFormat, or that holds a piece a journal
// value may not, does not split.
func decodeJournalEntry(k, v []byte, names *renderer) (JournalEntry, bool) {
	var e JournalEntry
	ns, rest, ok := bytes.Cut(k, []byte{0})
	if !ok {
		return e, false
	}
	id, gen, ok := bytes.Cut(rest, []byte{0})
	if !ok || len(ns) == 0 || len(id) == 0 || len(gen) != 8 {
		return e, false
	}
	e.Namespace, e.Table = string(ns), string(id)
	copy(e.Generation[16:], gen)
	pieces := len(v) > 0 && v[0] >= journalFormat
	if pieces && v[0] != journalFormat {
		return e, false
	}
	r := byteReader{b: v}
	if pieces {
		r.byte1()
	}
	e.Reason, e.Cause = ClearReason(r.str()), r.str()
	n := r.count()
	for range n {
		f, ok := readFinding(&r, pieces)
		if !ok {
			return e, false
		}
		if pieces {
			e.Findings = append(e.Findings, names.publish(f))
		} else {
			e.Findings = append(e.Findings, Finding{Reason: f.reason, Declaration: unnamed, Keys: f.keys})
		}
	}
	e.At = time.Unix(0, int64(r.uint64BE())) //nolint:gosec // G115: the stored two's complement of UnixNano
	return e, r.end()
}

// readFinding reads one stored finding: its reason, its pieces when
// pieces is true, else its declaration, which it drops, then its keys.
// A finding of pieces holds a clear trigger's reason.
func readFinding(r *byteReader, pieces bool) (finding, bool) {
	f := finding{reason: FindingReason(r.str())}
	if !pieces {
		r.str()
	} else {
		if !slices.Contains(clearOrder, f.reason) {
			return f, false
		}
		n := r.count()
		for range n {
			p := piece{kind: pieceKind(r.byte1()), side: r.byte1()}
			p.ns, p.table, p.name, p.revision = r.str(), r.str(), r.str(), r.str()
			if r.bad || !p.journaled() {
				return f, false
			}
			f.decl = append(f.decl, p)
		}
	}
	keys := r.count()
	if keys > maxFindingKeys {
		return f, false
	}
	for range keys {
		f.keys = append(f.keys, r.str())
	}
	return f, !r.bad
}

// PendingResets returns every unacknowledged entry, sorted by namespace
// ID, table ID and table generation (the last 8 bytes of Generation,
// big-endian), as this transaction sees them. Each entry's Generation
// carries this open's epoch. An entry that does not split answers a
// *CorruptError (CorruptRecord, Record LibraryJournal, Key the entry key's
// fingerprint); after the transaction ended it answers ErrTxDone.
func (r *ReadTx) PendingResets() ([]JournalEntry, error) {
	if !r.state.enter() {
		return nil, ErrTxDone
	}
	defer r.state.exit()
	return guardRead(func() ([]JournalEntry, error) { return journalEntries(r.tx, r.schema, r.epoch) })
}

// AckClear acknowledges the entry of the table whose table generation is
// generation's last 8 bytes; pass a Generation this open's PendingResets
// returned. It answers nil when no such entry is pending (a clean-up
// repeated after a crash), and ErrMisuse for a table the build does not
// declare, the zero Generation or another open's epoch half, each a clean
// refusal leaving the transaction usable. It answers ErrTxDone after the
// transaction ended and the poisoning fault on a poisoned transaction.
func (tx *Tx) AckClear(namespaceID, tableID string, generation Generation) error {
	return tx.mutate(func() error {
		switch {
		case generation == Generation{}:
			return refused(fmt.Errorf("%w: AckClear of the zero Generation", ErrMisuse))
		case tx.read.schema.tableOf(namespaceID, tableID) == nil:
			return refused(fmt.Errorf("%w: AckClear of a table the build does not declare", ErrMisuse))
		case [16]byte(generation[:16]) != tx.read.epoch:
			return refused(fmt.Errorf("%w: AckClear of a Generation another open read", ErrMisuse))
		}
		j := tx.phys.tx.Bucket(libraryBucket).Bucket(journalBucket)
		key := journalKey(namespaceID, tableID, binary.BigEndian.Uint64(generation[16:]))
		if j == nil || j.Get(key) == nil {
			return nil
		}
		if err := j.Delete(key); err != nil {
			return engineFault("delete a journal entry", err)
		}
		tx.phys.writes++
		return nil
	})
}

// pendingResets names each pending entry of tx's journal by its table and
// reason as s and this package declare them; a journal it cannot read names
// none, since PendingResets answers its error.
func pendingResets(tx *bbolt.Tx, s *Schema) [][2]string {
	entries, err := guardRead(func() ([]JournalEntry, error) { return journalEntries(tx, s, [16]byte{}) })
	if err != nil {
		return nil
	}
	lines := make([][2]string, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		table, reason := unnamed, unnamed
		if s.tableOf(e.Namespace, e.Table) != nil {
			table = e.Table
		}
		if slices.Contains(journalReasons, e.Reason) {
			reason = string(e.Reason)
		}
		lines = append(lines, [2]string{table, reason})
	}
	return lines
}

func logPending(l *slog.Logger, lines [][2]string) {
	for _, n := range lines {
		eventResetPending.log(l, n[0], n[1])
	}
}

// clearedEntries reads back from tx's journal the entries p's commit
// point wrote, as PendingResets reads them with the build s, their
// Generation's epoch half zero; nil when it cleared nothing.
func (p *plan) clearedEntries(tx *bbolt.Tx, s *Schema) ([]JournalEntry, error) {
	if len(p.cleared) == 0 {
		return nil, nil
	}
	j := tx.Bucket(libraryBucket).Bucket(journalBucket)
	names := &renderer{s: s, key: fileKey(tx), keyed: true}
	out := make([]JournalEntry, 0, len(p.cleared))
	for _, ct := range p.cleared {
		k := journalKey(ct.d.ns.id, ct.d.id, p.generation)
		var v []byte
		if j != nil {
			v = j.Get(k)
		}
		e, ok := decodeJournalEntry(k, v, names)
		if !ok {
			return nil, journalFault(&names.key, k)
		}
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b JournalEntry) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Table, b.Table))
	})
	return out, nil
}

// cloneEntries copies entries deeply.
func cloneEntries(entries []JournalEntry) []JournalEntry {
	if entries == nil {
		return nil
	}
	out := make([]JournalEntry, len(entries))
	for i := range entries {
		e := entries[i]
		e.Findings = slices.Clone(e.Findings)
		for j := range e.Findings {
			e.Findings[j].Keys = slices.Clone(e.Findings[j].Keys)
		}
		out[i] = e
	}
	return out
}
