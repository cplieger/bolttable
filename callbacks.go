package bolttable

import (
	"bytes"
	"context"
	"fmt"
	"slices"
)

// Change names one record a commit wrote or deleted, a record deleted with
// another one included.
type Change struct {
	Table string // the table's ID, as Table.ID answers it
	Key   []byte // the stored key, which Table.ParseKey reads
}

// ID answers the table's declaration ID, which a Change names it by.
func (t *Table[K, V]) ID() string {
	if d := t.table(); d != nil {
		return d.id
	}
	return ""
}

// ParseKey reads a stored key of t: a Change's Key, or the RowKey of a
// *CorruptError. A key the key codec refuses answers a *CorruptError with
// What CorruptRowKey.
func (t *Table[K, V]) ParseKey(stored []byte) (K, error) {
	var zero K
	d := t.table()
	if d == nil {
		return zero, fmt.Errorf("%w: ParseKey of a nil table", ErrMisuse)
	}
	k, err := d.parse(bytes.Clone(stored))
	if err != nil {
		return zero, &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptRowKey}
	}
	kk, _ := k.(K)
	return kk, nil
}

// CallbackHook names the hook a recovered panic came from.
type CallbackHook string

// The hooks a CallbackPanic names.
const (
	HookOnCommit    CallbackHook = "OnCommit"
	HookAfterCommit CallbackHook = "AfterCommit"
)

// CallbackPanic reports a panic recovered from an OnCommit or AfterCommit
// function. The commit it belongs to has succeeded.
type CallbackPanic struct {
	Panic *PanicError
	Hook  CallbackHook
	Label string // the operation label of the committing call (WithLabel)
}

// runState is what one run of a Tx records for its delivery.
type runState struct {
	caller  context.Context //nolint:containedctx // the committing call's context, which the run's delivery derives from
	seen    map[*tableDef]map[string]bool
	changes []Change // each record once, in the order first written
	after   []func(context.Context)
}

// changed records the write of d's row at key once.
func (r *runState) changed(d *tableDef, key []byte) {
	keys := r.seen[d]
	if keys == nil {
		keys = map[string]bool{}
		if r.seen == nil {
			r.seen = map[*tableDef]map[string]bool{}
		}
		r.seen[d] = keys
	}
	if !keys[string(key)] {
		keys[string(key)] = true
		r.changes = append(r.changes, Change{Table: d.id, Key: slices.Clone(key)})
	}
}

// AfterCommit registers fn to run once after the run's commit is durable,
// after OnCommit, in registration order. A run that wrote nothing still runs
// fn, once its rollback returned. fn never runs after a failed run, a
// discarded Batch run, or a commit that failed or whose outcome is unknown.
// Its context is OnCommit's. A nil fn answers ErrMisuse, a fault.
func (tx *Tx) AfterCommit(fn func(ctx context.Context)) error {
	if tx == nil || !tx.read.state.enter() {
		return ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return tx.fault
	}
	if fn == nil {
		tx.fault = fmt.Errorf("%w: AfterCommit of a nil function", ErrMisuse)
		return tx.fault
	}
	tx.run.after = append(tx.run.after, fn)
	return nil
}
