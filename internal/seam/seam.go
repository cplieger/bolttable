// Package seam holds the setters through which bolttabletest reaches the
// core's unexported test faults, and the readers through which its golden
// helpers call declared functions no exported handle exposes. The core
// assigns each one when it is initialised; nothing else assigns them.
package seam

// SetPublishFault is assigned by the core: while skip is true, every
// directory sync of a publication is a no-op, the crash suite's red
// control, which must then find a lost name.
var SetPublishFault func(skip bool)

// Declaration is a declared function's identity as the golden helpers
// read it. Schema is the *bolttable.Schema declaring it, Table the
// *bolttable.Table it writes through (a cascade's child), and Key encodes
// a key of that table under its key codec.
type Declaration struct {
	Schema   any
	Table    any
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

// SkipDeleteTotals is assigned by the core: the next n row deletes write
// no counter total, a fault the counter golden helper must find.
var SkipDeleteTotals func(n int)
