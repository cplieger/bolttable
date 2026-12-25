package bolttable

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"time"
)

// DrainError reports that maintenance could not drain the handle before
// its context ended. Nothing was closed and admission reopened.
// errors.Is(err, ctx.Err()) holds.
type DrainError struct {
	Err     error    // the context's error
	Op      string   // "reopen", "close", or "crash" from bolttabletest.Crash
	Holders []Holder // every holder still in flight, oldest first
}

// Error names the operation, each holder's kind and label, and the
// context's error.
func (e *DrainError) Error() string {
	held := make([]string, 0, len(e.Holders))
	for _, h := range e.Holders {
		held = append(held, string(h.Kind)+" "+h.Label)
	}
	return fmt.Sprintf("bolttable: %s could not drain the handle, %d in flight (%s): %v", e.Op, len(e.Holders), strings.Join(held, ", "), e.Err)
}

// Unwrap returns Err.
func (e *DrainError) Unwrap() error { return e.Err }

// Holder is one call, transaction, pin, delivery or maintenance
// operation in flight on a handle.
type Holder struct {
	Started time.Time
	Kind    HolderKind
	Label   string // the WithLabel label, or the caller's function name
}

// HolderKind names what a Holder is.
type HolderKind string

// The holder kinds.
const (
	HolderView        HolderKind = "view"
	HolderUpdate      HolderKind = "update"
	HolderBatch       HolderKind = "batch"
	HolderPin         HolderKind = "pin"
	HolderBackup      HolderKind = "backup" // a BackupTo copy
	HolderVerify      HolderKind = "verify"
	HolderDelivery    HolderKind = "delivery"    // OnCommit and AfterCommit functions running
	HolderMaintenance HolderKind = "maintenance" // another Open, Reopen or Close, or a library goroutine
)

// holder is one entry of an open's registry of what is in flight. pcs
// are the caller's frames when ctx carried no label, resolved only when
// a *DrainError names the holder.
type holder struct {
	started time.Time
	pin     *pinState // the pin a call through a pinned DB runs under
	kind    HolderKind
	label   string
	pcs     [8]uintptr
	n       int
}

// newHolder is a holder of kind started now, labelled by ctx's label or,
// with none, by its caller's frames.
func newHolder(ctx context.Context, kind HolderKind) *holder {
	c := &holder{kind: kind, label: labelOf(ctx), started: time.Now()}
	if c.label == "" {
		c.n = runtime.Callers(3, c.pcs[:])
	}
	return c
}

// report is c as a Holder: its label, else the first frame of its
// caller outside the package.
func (c *holder) report() Holder {
	h := Holder{Kind: c.kind, Label: c.label, Started: c.started}
	if h.Label != "" {
		return h
	}
	frames := runtime.CallersFrames(c.pcs[:c.n])
	for {
		f, more := frames.Next()
		if f.Function != "" && !strings.HasPrefix(f.Function, packagePrefix) && !strings.HasPrefix(f.Function, "runtime.") {
			h.Label = f.Function
			return h
		}
		if !more {
			return h
		}
	}
}

// packagePrefix begins the name of every function of this package, and
// of no function of its tests' package.
const packagePrefix = "github.com/cplieger/bolttable/v2."

// drain closes admission and waits within ctx for every holder to
// leave. On expiry it reopens admission and answers a *DrainError of op
// naming every holder left; a handle whose last holder left as ctx ended
// counts as drained, its admission kept closed.
func (h *handle) drain(ctx context.Context, op string) error {
	h.mu.Lock()
	if !h.draining {
		close(h.stop)
	}
	h.draining = true
	idle := make(chan struct{})
	if len(h.holders) == 0 {
		close(idle)
	} else {
		h.idle = idle
	}
	h.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
	}
	h.mu.Lock()
	if len(h.holders) == 0 {
		h.mu.Unlock()
		return nil
	}
	h.draining, h.idle, h.stop = false, nil, make(chan struct{})
	err := &DrainError{Op: op, Holders: h.inFlight(), Err: ctx.Err()}
	h.mu.Unlock()
	if h.resume != nil {
		h.resume()
	}
	return err
}

// inFlight answers h's holders, oldest first. The caller holds h.mu.
func (h *handle) inFlight() []Holder {
	out := make([]Holder, 0, len(h.holders))
	for c := range h.holders {
		out = append(out, c.report())
	}
	slices.SortStableFunc(out, func(a, b Holder) int { return a.Started.Compare(b.Started) })
	return out
}
