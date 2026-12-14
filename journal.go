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

// errJournalRecord is a journal key or value that does not split.
var errJournalRecord = &CorruptError{Namespace: libraryName, What: CorruptRecord}

// journalEntries reads every entry of tx's journal in key order, each
// Generation carrying epoch.
func journalEntries(tx *bbolt.Tx, epoch [16]byte) ([]JournalEntry, error) {
	j := tx.Bucket(libraryBucket).Bucket(journalBucket)
	if j == nil {
		return nil, nil
	}
	var out []JournalEntry
	c := j.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		e, ok := decodeJournalEntry(k, v)
		if !ok {
			return nil, errJournalRecord
		}
		copy(e.Generation[:16], epoch[:])
		out = append(out, e)
	}
	return out, nil
}

// decodeJournalEntry splits key k and value v, leaving the epoch half of
// Generation zero.
func decodeJournalEntry(k, v []byte) (JournalEntry, bool) {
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
	r := byteReader{b: v}
	e.Reason, e.Cause = ClearReason(r.str()), r.str()
	n := r.count()
	for range n {
		f := Finding{Reason: FindingReason(r.str()), Declaration: r.str()}
		keys := r.count()
		if keys > maxFindingKeys {
			return e, false
		}
		for range keys {
			f.Keys = append(f.Keys, r.str())
		}
		e.Findings = append(e.Findings, f)
	}
	e.At = time.Unix(0, int64(r.uint64BE())) //nolint:gosec // G115: the stored two's complement of UnixNano
	return e, r.end()
}

// PendingResets returns every unacknowledged entry, sorted by namespace
// ID, table ID and table generation (the last 8 bytes of Generation,
// big-endian), as this transaction sees them. Each entry's Generation
// carries this open's epoch. An entry that does not split answers a
// *CorruptError (CorruptRecord); after the transaction ended it answers
// ErrTxDone.
func (r *ReadTx) PendingResets() ([]JournalEntry, error) {
	if !r.state.enter() {
		return nil, ErrTxDone
	}
	defer r.state.exit()
	return guardRead(func() ([]JournalEntry, error) { return journalEntries(r.tx, r.epoch) })
}

// AckClear acknowledges the entry of the table whose table generation
// equals generation's table half (its last 8 bytes). Pass the Generation
// of a JournalEntry this open's PendingResets returned. It answers nil
// when no such entry is pending (a clean-up repeated after a crash that
// already acknowledged it), and ErrMisuse for a namespace and table ID
// the build does not declare, for the zero Generation, and for an epoch
// half other than this open's. Every refusal is clean: the transaction
// stays usable. It answers ErrTxDone after the transaction ended and the
// poisoning fault on a poisoned transaction.
func (tx *Tx) AckClear(namespaceID, tableID string, generation Generation) error {
	return tx.mutate(func() error {
		switch {
		case generation == Generation{}:
			return refused(fmt.Errorf("%w: AckClear of the zero Generation", ErrMisuse))
		case !tx.read.schema.declaresTable(namespaceID, tableID):
			return refused(fmt.Errorf("%w: AckClear of table %q of namespace %q, which the build does not declare", ErrMisuse, tableID, namespaceID))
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

// declaresTable reports whether s declares table id of namespace ns.
func (s *Schema) declaresTable(ns, id string) bool {
	return slices.ContainsFunc(s.tables, func(d *tableDef) bool { return d.ns.id == ns && d.id == id })
}

// logPending logs each pending entry of tx's journal once, as the open's
// bolttable.reset.pending line. A damaged journal logs nothing here: the
// app's PendingResets answers its *CorruptError.
func logPending(tx *bbolt.Tx, l *slog.Logger) {
	entries, err := guardRead(func() ([]JournalEntry, error) { return journalEntries(tx, [16]byte{}) })
	if err != nil {
		return
	}
	for _, e := range entries {
		eventResetPending.log(l, e.Table, string(e.Reason))
	}
}

// clearedEntries is the entries p's commit point wrote, read in the open
// whose epoch is epoch; nil when it cleared nothing.
func (p *plan) clearedEntries(epoch [16]byte) []JournalEntry {
	if len(p.cleared) == 0 {
		return nil
	}
	out := make([]JournalEntry, 0, len(p.cleared))
	for _, ct := range p.cleared {
		e := JournalEntry{Namespace: ct.d.ns.id, Table: ct.d.id, Reason: ct.reason, Cause: ct.cause, Findings: ct.findings, At: p.at}
		copy(e.Generation[:16], epoch[:])
		binary.BigEndian.PutUint64(e.Generation[16:], p.generation)
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b JournalEntry) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Table, b.Table))
	})
	return out
}

// cloneEntries copies entries deeply.
func cloneEntries(entries []JournalEntry) []JournalEntry {
	if entries == nil {
		return nil
	}
	out := make([]JournalEntry, len(entries))
	for i, e := range entries {
		e.Findings = slices.Clone(e.Findings)
		for j := range e.Findings {
			e.Findings[j].Keys = slices.Clone(e.Findings[j].Keys)
		}
		out[i] = e
	}
	return out
}
