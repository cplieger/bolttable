// Package seam holds the setters through which the test kits reach the
// core's unexported test faults and rewrites, and the readers through
// which bolttabletest's golden helpers call declared functions no exported
// handle exposes. The core assigns each one when it is initialised;
// nothing else assigns them.
package seam

import (
	"context"
	"time"
)

// SetPublishFault is assigned by the core: while skip is true, every
// directory sync of a publication is a no-op, the crash suite's red
// control, which must then find a lost name.
var SetPublishFault func(skip bool)

// Declaration is a declared function's identity as the golden helpers
// read it. Schema is the *bolttable.Schema declaring it, Table the
// *bolttable.Table it writes through (a cascade's child), Parent a
// cascade's parent table (nil for a counter), and Key encodes a key of
// Table under its key codec.
type Declaration struct {
	Schema   any
	Table    any
	Parent   any
	Key      func(k any) []byte
	Name     string // the qualified name
	Revision string
}

// DescribeCounter is assigned by the core: it answers a
// *bolttable.Counter's declaration, ok false for any other value.
var DescribeCounter func(c any) (d Declaration, ok bool)

// DescribeCascade is assigned by the core: it answers a
// *bolttable.Cascade's declaration, its Table the child table, ok false
// for any other value.
var DescribeCascade func(c any) (d Declaration, ok bool)

// CascadeOwner is assigned by the core: it calls the cascade's Owner or
// OwnerKey for a child row (k a child key, v a pointer to a child value)
// and answers the parent key encoded under the parent's key codec, nil
// when the function answers ok false. declared is false, with nothing
// called, when the cascade has neither function. An error or a panic of
// the function answers a *bolttable.CallbackError of kind owner.
var CascadeOwner func(c, k, v any) (parent []byte, declared bool, err error)

// CascadeChildren is assigned by the core: inside a read transaction (r
// a *bolttable.ReadTx), it answers the encoded child keys the first level
// of the cascade deletes for the encoded parent key, planned by the write
// pipeline's own walk.
var CascadeChildren func(r, c any, parent []byte) ([][]byte, error)

// Faults are bolttabletest.Faults as the core reads them; Commit describes
// one physical commit attempt to BeforeMeta and AfterMeta, with
// bolttabletest.Commit's fields.
type Faults struct {
	Commit     func(ctx context.Context) error
	AfterMeta  func(c Commit) bool
	BeforeMeta func(c Commit)
	Close      func() error
	Free       func(dir string) (int64, error)
}

// Commit is bolttabletest.Commit.
type Commit struct {
	Labels  []string
	N       uint64
	Library bool
}

// SetFaults is assigned by the core: it sets f on o, a *bolttable.Options.
var SetFaults func(o any, f Faults)

// Crash is assigned by the core: it stops h, a *bolttable.DB or
// *bolttable.Live, as bolttabletest.Crash describes, waiting up to wait for
// the calls in flight; an error names what was still in flight or why h
// cannot crash.
var Crash func(h any, wait time.Duration) error

// Rewrite is assigned by the core, for the test kits' fixtures of a
// stopped store: it applies r in one engine transaction to the store file
// lock leases, a held *bolttable.Lock, opened through the lease's
// directory, answering ErrLocked while a DB runs under lock or another
// open holds the file. The core encodes every record it changes.
var Rewrite func(lock any, r Rewriting) error

// Rewriting is what Rewrite changes; its zero value changes nothing.
type Rewriting struct {
	// Layout is added to the layout the build serves, and the sum stored
	// as the file's layout; zero keeps the stored layout.
	Layout int
	// Block adds to the first table the file's manifests store a
	// non-unique index no declaration can name, unless that table holds
	// it, so the build's open needs the index's rebuild, a step it lacks,
	// and answers ErrUpgradeBlocked.
	Block bool
}
