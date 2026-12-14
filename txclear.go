package bolttable

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ErrClearUnacknowledged is the commit's answer for a transaction that
// called Clear and left an entry its clear wrote pending. The transaction
// rolled back, so nothing it wrote committed, the clear included.
var ErrClearUnacknowledged = errors.New("bolttable: clear left entries unacknowledged")

// ClearBlock names one member of a clear closure that cannot be cleared.
type ClearBlock struct {
	Namespace string // namespace ID
	Table     string // table ID
	// Why is "stored-kept" (the file stores the table as kept) or
	// "unknown" (the file stores a table the build does not declare).
	Why string
}

// ClearRefusedError is Tx.Clear's answer when the stored contract blocks
// its closure. errors.Is(err, ErrNewerBuild) holds: every block is a
// contract a newer or other build stored.
type ClearRefusedError struct {
	Blocks []ClearBlock // sorted by namespace and table ID
}

// Error names each block's table, namespace and reason.
func (e *ClearRefusedError) Error() string {
	parts := make([]string, 0, len(e.Blocks))
	for _, b := range e.Blocks {
		parts = append(parts, fmt.Sprintf("table %s of namespace %s: %s", b.Table, b.Namespace, b.Why))
	}
	return "bolttable: clear refused by the stored contract: " + strings.Join(parts, ", ")
}

// Unwrap answers ErrNewerBuild.
func (*ClearRefusedError) Unwrap() error { return ErrNewerBuild }

// txClear is what a transaction's Clear wrote: each journal entry's key
// and table ID, which its commit requires acknowledged.
type txClear struct {
	keys   [][]byte
	tables []string
}

// Clear clears the named clearable tables and every table their clear
// closure reaches in this transaction, as its first write. It checks the
// closure against the stored manifests and the build, then runs steps 1 to
// 5 of "What a clear does", writing one reset-journal entry per cleared
// table. The caller reconciles its kept data and acknowledges each entry
// with AckClear in the same transaction: a commit with an entry this clear
// wrote still pending answers ErrClearUnacknowledged and rolls back. Clear
// answers ErrMisuse for no tables, a table named twice, a table of another
// schema, a kept table, a call inside Batch and a call after the
// transaction's first write; ErrNoOp with no Op bound, since each entry
// it writes holds the Op's Now (2.13); ErrReentrant from a callback context
// and inside an open iteration; a *ClearRefusedError when the stored contract
// blocks the closure; and ErrTxDone after the transaction ended. Every
// refusal is clean: nothing changed and the transaction stays usable. A
// quarantined clearable table may be named: a clear is how it is recovered.
func (tx *Tx) Clear(tables ...TableRef) error {
	named, err := tx.admitClear(tables)
	if err != nil {
		return err
	}
	return tx.mutate(func() error {
		p, err := tx.clearPlan(named)
		if err != nil {
			return err
		}
		return tx.applyClear(p)
	})
}

// admitClear is Clear's refusals decided before it reads the file,
// answering the named tables' declarations. None sets the mutation bit,
// so SetOp still binds after an ErrNoOp.
func (tx *Tx) admitClear(tables []TableRef) ([]*tableDef, error) {
	if tx == nil || !tx.read.state.enter() {
		return nil, ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return nil, tx.fault
	}
	// The count holds this call: another means Clear runs inside a call
	// of this transaction, a write running a declared function or a
	// cascade, or a Scan whose cursor the bucket moves would invalidate.
	if tx.run.before || tx.read.state.word.Load()&^txEnded > 1 {
		return nil, fmt.Errorf("%w: Tx.Clear inside a callback or an open iteration of its transaction", ErrReentrant)
	}
	var refusal string
	switch m := markerOf(tx.read.ctx); {
	case m != nil && m.batch:
		refusal = "Tx.Clear inside Batch"
	case tx.phys.writes > 0:
		refusal = "Tx.Clear after the transaction's first write"
	case len(tables) == 0:
		refusal = "Tx.Clear of no tables"
	}
	if refusal != "" {
		return nil, fmt.Errorf("%w: %s", ErrMisuse, refusal)
	}
	named, err := tx.clearDefs(tables)
	if err != nil {
		return nil, err
	}
	if !tx.opBound {
		return nil, fmt.Errorf("%w: Tx.Clear", ErrNoOp)
	}
	return named, nil
}

// clearDefs answers the declarations of tables, each a clearable table of
// the transaction's schema named once, or ErrMisuse.
func (tx *Tx) clearDefs(tables []TableRef) ([]*tableDef, error) {
	named := make([]*tableDef, 0, len(tables))
	for _, t := range tables {
		var d *tableDef
		if t != nil {
			d = t.table()
		}
		switch {
		case d == nil || d.ns.schema != tx.read.schema:
			return nil, fmt.Errorf("%w: Tx.Clear of a declaration of another schema", ErrMisuse)
		case slices.Contains(named, d):
			return nil, fmt.Errorf("%w: Tx.Clear names table %q twice", ErrMisuse, d.id)
		case !d.ns.clearable:
			return nil, fmt.Errorf("%w: Tx.Clear of kept table %q", ErrMisuse, d.id)
		}
		named = append(named, d)
	}
	return named, nil
}

// clearPlan computes the closure of named from the stored manifests and
// the build in the transaction's snapshot (2.12 step 2) and answers the
// plan that clears it, or the clean *ClearRefusedError naming its blocks.
func (tx *Tx) clearPlan(named []*tableDef) (*plan, error) {
	stored, err := storedManifests(tx.phys.tx)
	if err != nil {
		return nil, err
	}
	c := newComparison(tx.phys.tx, tx.read.schema, stored)
	c.undeclaredCascades()
	defs := c.declaredByID()
	var members []string
	cause := map[string]string{} // each member's first named table whose closure reaches it
	for _, d := range named {
		for _, id := range c.closure(d.id) {
			if !slices.Contains(members, id) {
				members, cause[id] = append(members, id), d.id
			}
		}
	}
	if blocks := c.txBlocks(members, defs); len(blocks) > 0 {
		return nil, refused(&ClearRefusedError{Blocks: blocks})
	}
	for _, id := range members {
		if _, ok := c.tables[id]; !ok {
			continue
		}
		ct := clearedTable{d: defs[id], reason: ClearRequested}
		if !slices.ContainsFunc(named, func(d *tableDef) bool { return d.id == id }) {
			ct.reason, ct.cause = c.reachedBy(id, members), cause[id]
		}
		c.cleared = append(c.cleared, ct)
	}
	slices.SortFunc(c.cleared, func(a, b clearedTable) int { return cmp.Compare(a.d.id, b.d.id) })
	return c.plan(nil)
}

// txBlocks answers the blocks among members, sorted by namespace and
// table ID.
func (c *comparison) txBlocks(members []string, defs map[string]*tableDef) []ClearBlock {
	var blocks []ClearBlock
	for _, id := range members {
		if why := c.txBlock(id, defs[id]); why != "" {
			blocks = append(blocks, ClearBlock{Namespace: c.namespaceOf(id, defs[id]), Table: id, Why: why})
		}
	}
	slices.SortFunc(blocks, func(a, b ClearBlock) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Table, b.Table))
	})
	return blocks
}

// txBlock answers why closure member id, declared as d (nil when the
// build does not declare it), blocks a Tx.Clear, or "" when it does not.
// The open records the build's kind, so a table the build declares kept
// is one the file stores as kept.
func (c *comparison) txBlock(id string, d *tableDef) string {
	st, stored := c.tables[id]
	switch {
	case stored && !st.m.clearable, d != nil && !d.ns.clearable:
		return "stored-kept"
	case d == nil:
		return "unknown"
	}
	return ""
}

// namespaceOf answers the namespace ID that stores table id, or that
// declares it as d when the file does not store it.
func (c *comparison) namespaceOf(id string, d *tableDef) string {
	if st, ok := c.tables[id]; ok {
		return st.m.namespace
	}
	return d.ns.id
}

// undeclaredCascades records both ends of each stored cascade the build
// does not declare at its identity, which a clear of either end reaches.
func (c *comparison) undeclaredCascades() {
	declared := map[string]bool{}
	for _, d := range c.s.tables {
		for _, cs := range d.cascades {
			declared[string(cs.identity())] = true
		}
	}
	for _, ns := range slices.Sorted(maps.Keys(c.ns)) {
		for _, id := range c.ns[ns].cascades {
			if !declared[string(id)] {
				parent, child := cascadeEnds(id)
				c.differing = append(c.differing, [2]string{parent, child})
			}
		}
	}
}

// applyClear runs steps 1 to 5 of "What a clear does" for p in the
// transaction, its entries at the bound Op's Now and its mark at the
// transaction's first reserved revision.
func (tx *Tx) applyClear(p *plan) error {
	btx := tx.phys.tx
	seqs, err := p.moveCleared(btx)
	if err != nil {
		return err
	}
	if err := p.recreateCleared(btx, seqs); err != nil {
		return err
	}
	lib := btx.Bucket(libraryBucket)
	if err := p.writeContract(lib); err != nil {
		return err
	}
	p.at = tx.op.Now
	if err := p.writeJournal(lib); err != nil {
		return err
	}
	if err := tx.phys.logMark(); err != nil {
		return err
	}
	tc := &txClear{}
	for _, ct := range p.cleared {
		tc.keys = append(tc.keys, journalKey(ct.d.ns.id, ct.d.id, p.generation))
		tc.tables = append(tc.tables, ct.d.id)
	}
	tx.clear, tx.phys.cleared = tc, true
	return nil
}

// clearAcknowledged is the commit's check of the entries the
// transaction's Clear wrote (2.12 step 5): one still pending answers
// ErrClearUnacknowledged, naming its table.
func (tx *Tx) clearAcknowledged() error {
	if tx.clear == nil {
		return nil
	}
	j := tx.phys.tx.Bucket(libraryBucket).Bucket(journalBucket)
	var pending []string
	for i, k := range tx.clear.keys {
		if j != nil && j.Get(k) != nil {
			pending = append(pending, tx.clear.tables[i])
		}
	}
	if len(pending) > 0 {
		return fmt.Errorf("%w: table %s", ErrClearUnacknowledged, strings.Join(pending, ", "))
	}
	return nil
}
