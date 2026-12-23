package bolttable

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
)

// Context returns the call's context with a marker of this transaction and
// its open. Code inside the transaction passes it on. After the
// transaction it answers the same context, whose marker still refuses
// what it refused during the transaction.
func (tx *Tx) Context() context.Context { return tx.read.ctx }

// Context returns the call's context with a marker of this transaction and
// its open.
func (r *ReadTx) Context() context.Context { return r.ctx }

// Derived contexts inherit the marker. Keep the prior marker so nested
// calls still see outer transactions on other files. Create's initial
// transaction has no open handle.
type marker struct {
	open  *handle
	prev  *marker
	path  string // the absolute path of the marked file
	kind  markKind
	batch bool
}

type markKind uint8

const (
	markWrite markKind = iota
	markRead
	markDelivery
	markHook
)

type markerKey struct{}

func mark(ctx context.Context, m marker) context.Context {
	m.prev, _ = ctx.Value(markerKey{}).(*marker)
	return context.WithValue(ctx, markerKey{}, &m)
}

func markerOf(ctx context.Context) *marker {
	m, _ := ctx.Value(markerKey{}).(*marker)
	return m
}

// A context retained across reopen still belongs to the same Live
// for reentrancy checks.
func (h *handle) owns(m *marker) bool {
	return m.open == h || h.live != nil && m.open != nil && m.open.live == h.live
}

func (h *handle) refuseNested(ctx context.Context, call string, write bool) error {
	return refuseNested(ctx, h.owns, h.path, call, write)
}

// Same-handle transactions and callback writes can wait on themselves.
// Batch reruns can repeat cross-file writes.
// Order nested writers by path to avoid opposite acquisition orders.
// A writable handle's read can block remapping at commit, so reject
// cross-file transactions inside it.
// See https://github.com/etcd-io/bbolt/blob/v1.5.1/db.go (DB.mmap).
func refuseNested(ctx context.Context, owns func(*marker) bool, path, call string, write bool) error {
	batch, inRead, outOfOrder := false, false, false
	for m := markerOf(ctx); m != nil; m = m.prev {
		if !owns(m) {
			batch = batch || m.batch
			inRead = inRead || m.kind == markRead && m.open.ws != nil
			outOfOrder = outOfOrder || write && m.kind == markWrite && path <= m.path
			continue
		}
		if err := refuseSameHandle(m, call, write); err != nil {
			return err
		}
	}
	switch {
	case write && batch:
		return fmt.Errorf("%w: %s on another file from a Batch member, whose fn may run again", ErrMisuse, call)
	case inRead:
		return fmt.Errorf("%w: %s: transaction on another file inside a read", ErrReentrant, call)
	case outOfOrder:
		return fmt.Errorf("%w: %s: write on another file out of path order", ErrReentrant, call)
	}
	return nil
}

func refuseSameHandle(m *marker, call string, write bool) error {
	switch {
	case m.kind == markHook:
	case m.kind == markDelivery && write:
		return fmt.Errorf("%w: %s inside a commit callback of the same handle", ErrReentrant, call)
	case m.kind == markDelivery:
	case write:
		return fmt.Errorf("%w: %s inside a transaction of the same handle", ErrReentrant, call)
	default:
		return fmt.Errorf("%w: %s inside a transaction of the same handle; use tx.Read()", ErrReentrant, call)
	}
	return nil
}

func (h *handle) refuseWait(ctx context.Context, call string) error {
	return refuseWait(ctx, h.owns, call)
}

// Reject a call that would wait for the marked call to return.
func refuseWait(ctx context.Context, owns func(*marker) bool, call string) error {
	for m := markerOf(ctx); m != nil; m = m.prev {
		if owns(m) {
			return fmt.Errorf("%w: %s from inside a transaction or callback of the same handle", ErrReentrant, call)
		}
	}
	return nil
}

func leaseTriedOnce(ctx context.Context, err error) error {
	if markerOf(ctx) != nil && errors.Is(err, ErrLocked) {
		return fmt.Errorf("%w: lease tried once from inside a transaction or callback", err)
	}
	return err
}

// The ended bit and active count share one atomic word so a late call
// cannot enter after shutdown observes zero active calls.
type txState struct {
	idle chan struct{} // closed by the exit that leaves no call in progress after the end
	word atomic.Uint64
}

const txEnded = 1 << 63

func (s *txState) enter() bool {
	for {
		w := s.word.Load()
		if w&txEnded != 0 {
			return false
		}
		if s.word.CompareAndSwap(w, w+1) {
			return true
		}
	}
}

func (s *txState) exit() {
	if s.word.Add(^uint64(0)) == txEnded {
		close(s.idle)
	}
}

// Publish idle before setting the ended bit so the last exit can close it.
func (s *txState) end() {
	s.idle = make(chan struct{})
	if s.word.Or(txEnded)&^txEnded != 0 {
		<-s.idle
	}
}
