package bolttable

import (
	"bytes"
	"context"
	"fmt"
	"slices"
)

// Pending is what BeforeCommit receives for one run. Its slices are
// copies that BeforeCommit may keep.
type Pending struct {
	// Touched holds the subjects the run's writes and Touch calls
	// recorded, in the order first recorded.
	Touched []Subject
	// Marks holds the run's marks, in the order first recorded.
	Marks []string
	// Removed holds the rows a cascade deleted in this run (and, later, a
	// sweep), in delete order. It is filled only when BeforeCommit is
	// set, and never by a clear.
	Removed []Removed
	// Rev is the revision the run reserves.
	Rev uint64
}

// RemoveCause says why a row in Pending.Removed was deleted.
type RemoveCause string

// The causes of a Removed.
const (
	RemovedByCascade RemoveCause = "cascade"
	RemovedBySweep   RemoveCause = "sweep" // produced by the sweeps of a later release
)

// Removed is one row a library-started delete removed.
type Removed struct {
	Table  string // the row's qualified table name
	Cause  RemoveCause
	Root   string // the qualified table name of the delete or sweep root
	Key    []byte // the stored key bytes
	Old    []byte // the stored value bytes; only the header when Header is set
	Header bool   // Old is a header-only table's header
}

// DecodeRemoved decodes r into a fresh key and value. A Removed of
// another table answers ErrMisuse; stored bytes that do not decode answer
// a *CorruptError. A Removed with Header set answers ErrMisuse:
// DecodeRemovedBlob reads it.
func (t *Table[K, V]) DecodeRemoved(r Removed) (K, *V, error) { //nolint:gocritic // hugeParam: Removed is the exported signature
	var zero K
	d := t.table()
	switch {
	case d == nil:
		return zero, nil, fmt.Errorf("%w: DecodeRemoved of a nil table", ErrMisuse)
	case r.Header:
		return zero, nil, fmt.Errorf("%w: DecodeRemoved of a header-only row of %s; DecodeRemovedBlob reads it", ErrMisuse, r.Table)
	case r.Table != d.qualified():
		return zero, nil, fmt.Errorf("%w: DecodeRemoved of a row of %s on table %s", ErrMisuse, r.Table, d.qualified())
	}
	k, err := d.parse(bytes.Clone(r.Key))
	if err != nil {
		return zero, nil, &CorruptError{Namespace: d.ns.name, Table: d.name, What: CorruptRowKey}
	}
	v, err := d.decode(bytes.Clone(r.Old))
	if err != nil {
		return zero, nil, d.undecodable(r.Key, "")
	}
	kk, _ := k.(K)
	vv, _ := v.(*V)
	return kk, vv, nil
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
	Rev   uint64 // the change's revision; 0 when the run reserved none
}

// beforeCommitFunc is Options.BeforeCommit's type.
type beforeCommitFunc = func(tx *Tx, p *Pending) ([]Subject, error)

// runState is what one run of a Tx records for its change and its
// delivery.
type runState struct {
	delivery context.Context //nolint:containedctx // the run's delivery context, derived from the call's when the run begins
	label    string          // the call's label, read when the run begins
	seen     map[string]struct{}
	changes  []*Change // the changes the run reserved, in revision order: a Tx.Clear's mark, then the change the finish step logged
	subjects []Subject
	marks    []string
	after    []func(context.Context)
	removed  []Removed
	before   bool // the run is inside BeforeCommit
	birth    bool // Create's init, whose commit delivers nothing
	removals bool // BeforeCommit is set, so cascaded rows are copied
}

// touch records s once, in first-recorded order.
func (r *runState) touch(s Subject) {
	if r.seen == nil {
		r.seen = map[string]struct{}{}
	}
	if _, ok := r.seen[string(s)]; !ok {
		r.seen[string(s)] = struct{}{}
		r.subjects = append(r.subjects, s)
	}
}

// Mark records m in the run's change, so the run reserves a revision even
// when it writes nothing. A mark recorded twice is kept once. An empty m
// answers ErrMisuse, a fault. Mark is allowed inside BeforeCommit. It
// answers ErrTxDone after the transaction ended and the poisoning fault on
// a poisoned transaction, recording nothing.
func (tx *Tx) Mark(m string) error {
	return tx.record(func() error {
		if m == "" {
			return fmt.Errorf("%w: an empty mark", ErrMisuse)
		}
		if !slices.Contains(tx.run.marks, m) {
			tx.run.marks = append(tx.run.marks, m)
		}
		return nil
	})
}

// Touch records s as a subject of the run's change without a write. s
// must name a row of a declared table that is not Silent, with a key of
// 1 byte to the engine's key limit; another s, and any Touch inside
// BeforeCommit, answer ErrMisuse, a fault. A subject recorded twice is
// kept once. It answers ErrTxDone and the poisoning fault as Mark does.
func (tx *Tx) Touch(s Subject) error {
	return tx.record(func() error {
		if tx.run.before {
			return fmt.Errorf("%w: Touch inside BeforeCommit, whose returned subjects are the change's", ErrMisuse)
		}
		if err := tx.read.schema.checkSubject(s); err != nil {
			return err
		}
		tx.run.touch(bytes.Clone(s))
		return nil
	})
}

// AfterCommit registers fn to run once after the run's commit is durable,
// after OnCommit received the run's change, in registration order. A run
// of a transaction that wrote nothing still runs fn, in the same order,
// with no change, once its rollback returned. fn never runs after a failed
// run, a discarded Batch run, or a commit that failed or whose outcome is
// unknown. Its context is OnCommit's. A nil fn, or one registered in
// Create's init (whose birth commit delivers nothing), answers ErrMisuse,
// a fault; it answers ErrTxDone and the poisoning fault as Mark does.
func (tx *Tx) AfterCommit(fn func(ctx context.Context)) error {
	return tx.record(func() error {
		switch {
		case fn == nil:
			return fmt.Errorf("%w: AfterCommit of a nil function", ErrMisuse)
		case tx.run.birth:
			return fmt.Errorf("%w: AfterCommit in Create's init, whose birth commit delivers nothing", ErrMisuse)
		}
		tx.run.after = append(tx.run.after, fn)
		return nil
	})
}

// record runs one of the run's recording calls: ErrTxDone after the end,
// the poisoning fault, and any error of do poisons.
func (tx *Tx) record(do func() error) error {
	if tx == nil || !tx.read.state.enter() {
		return ErrTxDone
	}
	defer tx.read.state.exit()
	if tx.fault != nil {
		return tx.fault
	}
	if err := do(); err != nil {
		tx.fault = err
		return err
	}
	return nil
}

// refuseInBeforeCommit refuses a write to d inside BeforeCommit unless d
// is Silent: the hook's returned subjects are the change's, so a write
// that records one is refused, a fault.
func (tx *Tx) refuseInBeforeCommit(d *tableDef) error {
	if tx.run.before && !d.silent {
		return fmt.Errorf("%w: a write to non-silent table %s inside BeforeCommit", ErrMisuse, d.qualified())
	}
	return nil
}

// finish is the run's finish step, after fn returned nil on an
// unpoisoned transaction whose context is live: it records a Tx.Clear's
// mark among the run's changes, then a run that recorded a subject or a
// mark reserves the next revision, runs before when set, and logs its
// change in its own engine transaction.
func (tx *Tx) finish(before beforeCommitFunc) error {
	r := &tx.run
	if tx.clear != nil {
		// Tx.Clear is the transaction's first write and runs at most once,
		// so the newest mark the head records is its mark.
		r.changes = append(r.changes, &Change{Rev: tx.phys.head.lastMark, Reserved: &Reserved{Kind: ReservedMark}})
	}
	if len(r.subjects) == 0 && len(r.marks) == 0 {
		return nil
	}
	rev, err := tx.phys.reserve()
	if err != nil {
		return err
	}
	subjects := r.subjects
	if before != nil {
		subjects, err = tx.beforeCommit(before, rev)
		if err != nil || tx.fault != nil {
			return err
		}
	}
	c := &Change{Rev: rev, Subjects: cloneSubjects(subjects), Marks: slices.Clone(r.marks)}
	if err := tx.phys.logChange(c); err != nil {
		return err
	}
	r.changes = append(r.changes, c)
	return nil
}

// beforeCommit runs BeforeCommit in the run's BeforeCommit phase and
// answers its returned subjects, checked against the subject rules and
// each kept once. fn's Tx has ended, so BeforeCommit gets a Tx of its own
// over the run, ended when it returns, whose state the run then takes.
func (tx *Tx) beforeCommit(before beforeCommitFunc, rev uint64) ([]Subject, error) {
	r := &tx.run
	p := &Pending{Rev: rev, Touched: cloneSubjects(r.subjects), Marks: slices.Clone(r.marks), Removed: slices.Clone(r.removed)}
	bt := *tx
	bt.read.state = new(txState)
	bt.run.before = true
	defer bt.read.end()
	returned, err := before(&bt, p)
	bt.read.end()
	bt.run.before = false
	tx.op, tx.fault, tx.run, tx.opBound, tx.mutated = bt.op, bt.fault, bt.run, bt.opBound, bt.mutated
	if err != nil {
		return nil, err
	}
	var out runState
	for _, s := range returned {
		if err := tx.read.schema.checkSubject(s); err != nil {
			tx.fault = fmt.Errorf("BeforeCommit returned a bad subject: %w", err)
			return nil, tx.fault
		}
		out.touch(s)
	}
	return out.subjects, nil
}

func cloneSubjects(in []Subject) []Subject {
	out := make([]Subject, len(in))
	for i, s := range in {
		out[i] = bytes.Clone(s)
	}
	return out
}
