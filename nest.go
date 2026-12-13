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

// marker is the context value of every context the library hands to app
// code: what it marks, of which open and file, and whether it is a Batch
// member's run. A marker is found by value, so a derived context keeps
// it, and prev is the marker the context already held, from a transaction
// of another file. open is nil for Create's birth transaction, which has
// no open yet.
type marker struct {
	open  *handle
	prev  *marker
	path  string // the absolute path of the marked file
	kind  markKind
	batch bool
}

type markKind uint8

const (
	markWrite    markKind = iota // a write transaction
	markRead                     // a read transaction
	markDelivery                 // a commit callback's context: writes and waits are refused, reads admitted
	markHook                     // an open hook's context: reads and writes admitted, waits refused
)

type markerKey struct{}

// mark is ctx with m, whose prev it sets.
func mark(ctx context.Context, m marker) context.Context {
	m.prev, _ = ctx.Value(markerKey{}).(*marker)
	return context.WithValue(ctx, markerKey{}, &m)
}

func markerOf(ctx context.Context) *marker {
	m, _ := ctx.Value(markerKey{}).(*marker)
	return m
}

// owns reports whether m names h, or another open of the Live h serves,
// so a context of one open of a Live is refused by every other.
func (h *handle) owns(m *marker) bool {
	return m.open == h || h.live != nil && m.open != nil && m.open.live == h.live
}

// refuseNested checks ctx's markers before h admits call, a read or a
// write.
func (h *handle) refuseNested(ctx context.Context, call string, write bool) error {
	return refuseNested(ctx, h.owns, h.path, call, write)
}

// refuseNested checks ctx's markers before a read or a write call on the
// file at path of the handle owns recognises: a transaction of the same
// handle waits on itself, and a write from a commit callback would wait
// for its own delivery. On another file, a write from a Batch member's run
// would repeat when the member's fn runs again; any transaction inside a
// read of a writable handle, and a write inside a write on a file whose
// path sorts after path, can deadlock with a commit growing the other
// file's mapping, which waits for its reads. A ReadDB never commits, so a
// read of one holds back no commit. An open hook's context is admitted.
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

// refuseSameHandle answers a call's refusal under m, a marker of the
// call's own handle, or nil when m admits it.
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

// refuseWait checks ctx's markers before a call that waits for every call
// in flight on h, the one ctx came from included.
func (h *handle) refuseWait(ctx context.Context, call string) error {
	return refuseWait(ctx, h.owns, call)
}

// refuseWait checks ctx's markers before a call that waits for every
// call in flight on the handle owns recognises.
func refuseWait(ctx context.Context, owns func(*marker) bool, call string) error {
	for m := markerOf(ctx); m != nil; m = m.prev {
		if owns(m) {
			return fmt.Errorf("%w: %s from inside a transaction or callback of the same handle", ErrReentrant, call)
		}
	}
	return nil
}

// leaseTriedOnce is a lease call's answer from a marked context, which
// tries the lease once: waiting could wait for the caller's own open.
func leaseTriedOnce(ctx context.Context, err error) error {
	if markerOf(ctx) != nil && errors.Is(err, ErrLocked) {
		return fmt.Errorf("%w: lease tried once from inside a transaction or callback", err)
	}
	return err
}

// txState is a transaction's ended bit and its count of calls in
// progress, in one word, so the end never races a late call: a call
// enters while the bit is clear, and the end sets the bit and then waits
// for the count to reach zero before the engine transaction ends.
type txState struct {
	idle chan struct{} // closed by the exit that leaves no call in progress after the end
	word atomic.Uint64
}

const txEnded = 1 << 63

// enter registers a call; false once the transaction has ended.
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

// end sets the ended bit and waits for the calls in progress, which only
// a goroutine that kept the transaction past its function can hold. idle
// is made before the bit is set, so the exit that sees the bit reads it.
func (s *txState) end() {
	s.idle = make(chan struct{})
	if s.word.Or(txEnded)&^txEnded != 0 {
		<-s.idle
	}
}
