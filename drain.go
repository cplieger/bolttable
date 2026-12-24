package bolttable

import (
	"context"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strings"
	"time"
)

// holder is one entry of an open's registry of what is in flight, for the
// error of a Close that ran out of time. pcs are the caller's frames.
type holder struct {
	started time.Time
	kind    string
	pcs     [8]uintptr
	n       int
}

// The kinds of holder.
const (
	holdView     = "View"
	holdUpdate   = "Update"
	holdBatch    = "Batch"
	holdCopy     = "copy"
	holdDelivery = "commit callback"
	holdLibrary  = "the library"
)

// newHolder is a holder of kind started now.
func newHolder(kind string) *holder {
	c := &holder{kind: kind, started: time.Now()}
	c.n = runtime.Callers(3, c.pcs[:])
	return c
}

// String is c's kind and the first frame of its caller outside the package.
func (c *holder) String() string {
	frames := runtime.CallersFrames(c.pcs[:c.n])
	for more := c.n > 0; more; {
		var f runtime.Frame
		if f, more = frames.Next(); f.Function != "" && !strings.HasPrefix(f.Function, packagePrefix) && !strings.HasPrefix(f.Function, "runtime.") {
			return c.kind + " from " + f.Function
		}
	}
	return c.kind
}

// packagePrefix begins the name of every function of this package, and
// of no function of its tests' package.
const packagePrefix = "github.com/cplieger/bolttable/v2."

// drain closes admission and waits within ctx for every holder to
// leave. On expiry it reopens admission and answers an error of op naming
// what still runs, which wraps ctx's; a handle whose last holder left as ctx
// ended counts as drained, its admission kept closed.
func (h *handle) drain(ctx context.Context, op string) error {
	h.mu.Lock()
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
	defer h.mu.Unlock()
	if len(h.holders) == 0 {
		return nil
	}
	h.draining, h.idle = false, nil
	held := slices.SortedFunc(maps.Keys(h.holders), func(a, b *holder) int { return a.started.Compare(b.started) })
	return stillRunning(op, held, ctx.Err())
}

func stillRunning(op string, held []*holder, cause error) error {
	names := make([]string, len(held))
	for i, h := range held {
		names[i] = h.String()
	}
	return fmt.Errorf("bolttable: %s: the store stays open, for this still runs: %s: %w", op, strings.Join(names, ", "), cause)
}
