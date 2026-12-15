package main

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/cplieger/bolttable/v2"
	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// opKey is the context key of the operation number each operation's call
// carries beside its op-<i> label, for Faults.Commit to select it by.
type opKey struct{}

func opLabel(i uint64) string { return "op-" + strconv.FormatUint(i, 10) }

// opContext is operation i's call context from parent, labelled op-<i>.
func opContext(parent context.Context, i uint64) context.Context {
	return context.WithValue(bolttable.WithLabel(parent, opLabel(i)), opKey{}, i)
}

// errCommitFault is the workload's Faults.Commit failure.
var errCommitFault = errors.New("crashload: a simulated commit failure")

// options are every open's options: the store's name and build, one copy
// kept for the clear phase, and the faults that mark each physical commit
// and fail or fence the operations failOp and fenceOp name.
func (w *workload) options() bolttable.Options {
	o := bolttable.Options{Name: "crash", Build: "crashload", Reset: bolttable.ResetPolicy{Keep: 1}}
	return bolttabletest.WithFaults(o, bolttabletest.Faults{
		Commit: func(ctx context.Context) error {
			if i, ok := ctx.Value(opKey{}).(uint64); ok && i == w.failOp {
				return errCommitFault
			}
			return nil
		},
		BeforeMeta: func(c bolttabletest.Commit) { w.markCommit("attempt", c) },
		AfterMeta: func(c bolttabletest.Commit) bool {
			w.markCommit("commit", c)
			return w.fenceOp != 0 && slices.Contains(c.Labels, opLabel(w.fenceOp))
		},
	})
}

// markCommit writes the attempt or commit mark of c: the verb, c's
// ordinal on its open, then its calls' labels in join order. A hook
// answers no error, so a failed mark is kept for the call's answer.
func (w *workload) markCommit(verb string, c bolttabletest.Commit) {
	line := strings.Join(append([]string{verb, strconv.FormatUint(c.N, 10)}, c.Labels...), " ")
	if err := w.mark(line); err != nil {
		w.hookMu.Lock()
		w.hookErr = errors.Join(w.hookErr, err)
		w.hookMu.Unlock()
	}
}

// hookError answers and clears the marks the hooks failed to write.
func (w *workload) hookError() error {
	w.hookMu.Lock()
	defer w.hookMu.Unlock()
	err := w.hookErr
	w.hookErr = nil
	return err
}
