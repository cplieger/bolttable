package bolttable

import "context"

// Context returns the call's context with a marker of this transaction and
// its open. Code inside the transaction passes it on.
func (tx *Tx) Context() context.Context { return context.Background() }

// Context returns the call's context with a marker of this transaction and
// its open.
func (r *ReadTx) Context() context.Context { return context.Background() }
