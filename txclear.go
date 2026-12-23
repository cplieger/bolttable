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

// ClearBlock names one member of a clear closure that cannot be cleared,
// each ID "[*]" where the build declares none.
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
	Blocks []ClearBlock // sorted by namespace ID, then table ID, compared before a name reads [*]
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

// txClear pairs journal keys with table IDs so the commit check can
// name each unacknowledged table.
type txClear struct {
	keys   [][]byte
	tables []string
}

// Clear clears the named clearable tables, a quarantined one included,
// and every table their clear closure reaches, as the transaction's first
// write and as an open's clear does. Each cleared table gets a reset-journal
// entry to acknowledge with AckClear in the transaction, else its commit
// answers ErrClearUnacknowledged. Clean refusals, the transaction usable:
// ErrMisuse (no, repeated, kept or another schema's tables; in Batch; after
// a write), ErrNoOp with no Op bound, ErrReentrant in a callback or an open
// iteration, *ClearRefusedError for a blocked closure, ErrTxDone once ended.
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

// Run admission before mutate so a missing Op leaves the mutation bit
// untouched for SetOp.
func (tx *Tx) admitClear(tables []TableRef) ([]*tableDef, error) {
	if tx == nil || !tx.read.state.enter() {
		return nil, ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return nil, tx.fault
	}
	// Clear counts itself. A write callback or scan can still hold
	// pending writes or a cursor that moving buckets would invalidate.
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

// Use this snapshot's stored manifests so the clear respects changes
// to the stored contract since open.
func (tx *Tx) clearPlan(named []*tableDef) (*plan, error) {
	stored, err := storedManifests(tx.phys.tx, tx.read.schema)
	if err != nil {
		return nil, err
	}
	c := newComparison(tx.phys.tx, tx.read.schema, stored)
	c.undeclaredCascades()
	var members []string
	cause := map[string]string{} // each member's first named table whose closure reaches it
	for _, d := range named {
		for _, id := range c.closure(d.id) {
			if !slices.Contains(members, id) {
				members, cause[id] = append(members, id), d.id
			}
		}
	}
	if blocks := c.txBlocks(members); len(blocks) > 0 {
		return nil, refused(&ClearRefusedError{Blocks: blocks})
	}
	for _, id := range members {
		if _, ok := c.tables[id]; !ok {
			continue
		}
		ct := clearedTable{d: c.decl[id], reason: ClearRequested}
		if !slices.Contains(named, ct.d) {
			ct.reason, ct.cause = c.reachedBy(id, members), cause[id]
		}
		c.cleared = append(c.cleared, ct)
	}
	slices.SortFunc(c.cleared, func(a, b clearedTable) int { return cmp.Compare(a.d.id, b.d.id) })
	return c.plan(nil)
}

// Sort before rendering because distinct IDs can both become [*].
func (c *comparison) txBlocks(members []string) []ClearBlock {
	var blocks []ClearBlock
	for _, id := range members {
		if why := c.txBlock(id); why != "" {
			blocks = append(blocks, ClearBlock{Namespace: c.namespaceOf(id), Table: id, Why: why})
		}
	}
	slices.SortFunc(blocks, func(a, b ClearBlock) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Table, b.Table))
	})
	for i, b := range blocks {
		blocks[i].Namespace, blocks[i].Table = c.s.render(new(namespacePiece(b.Namespace))), c.s.render(new(tablePiece(b.Namespace, b.Table)))
	}
	return blocks
}

// Check both stored and declared kinds so either can block the clear.
func (c *comparison) txBlock(id string) string {
	st, stored := c.tables[id]
	d := c.decl[id]
	switch {
	case stored && !st.m.clearable, d != nil && !d.ns.clearable:
		return "stored-kept"
	case d == nil:
		return "unknown"
	}
	return ""
}

// A stored cascade's child can be absent from both the file and schema,
// leaving its namespace unset.
func (c *comparison) namespaceOf(id string) string {
	if st, ok := c.tables[id]; ok {
		return st.m.namespace
	}
	if d := c.decl[id]; d != nil {
		return d.ns.id
	}
	return ""
}

// Record both ends of undeclared stored cascades so a clear of either
// table checks the other.
func (c *comparison) undeclaredCascades() {
	declared := c.declaredCascadeKeys()
	for _, ns := range slices.Sorted(maps.Keys(c.ns)) {
		for _, id := range c.ns[ns].cascades {
			if !declared[cascadeKey(ns, id)] {
				parent, child := cascadeEnds(id)
				c.differing = append(c.differing, [2]string{parent, child})
			}
		}
	}
}

// applyClear writes the journal and change-log mark in the same
// transaction as the bucket moves so they commit or roll back together.
func (tx *Tx) applyClear(p *plan) error {
	btx := tx.phys.tx
	if err := p.takeAttempt(btx.Bucket(libraryBucket)); err != nil {
		return err
	}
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

// Check only this clear's entries so earlier pending resets do not
// prevent the transaction from committing.
func (tx *Tx) clearAcknowledged() error {
	if tx.clear == nil {
		return nil
	}
	var pending []string
	if err := guardFault("clear acknowledgement", func() error {
		j := tx.phys.tx.Bucket(libraryBucket).Bucket(journalBucket)
		for i, k := range tx.clear.keys {
			if j != nil && j.Get(k) != nil {
				pending = append(pending, tx.clear.tables[i])
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(pending) > 0 {
		return fmt.Errorf("%w: table %s", ErrClearUnacknowledged, strings.Join(pending, ", "))
	}
	return nil
}
