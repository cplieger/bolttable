package bolttable

import "runtime/debug"

// commitOutcome is the meta check's answer for a failed Commit.
type commitOutcome int

const (
	commitUnknown commitOutcome = iota
	commitKnown
)

// metaCheck places a failed Commit whose attempted ID was attempted,
// still under the writer: a read transaction serves the meta the file
// now holds, through the page cache the engine's writes share with its
// mapping. A read that cannot begin, or panics, is no evidence either way.
func (h *handle) metaCheck(attempted int) commitOutcome {
	served, ok := h.servedID()
	if !ok {
		return commitUnknown
	}
	return classifyMeta(served, attempted-1, attempted)
}

// classifyMeta compares the ID the engine serves after a failed Commit
// with the predecessor's and the attempted one, by equality only: the
// predecessor's places the failure before the meta write, so nothing of
// the transaction is visible; the attempted ID means the meta reached the
// file, and any other ID cannot be placed.
func classifyMeta(served, predecessor, attempted int) commitOutcome {
	if served == predecessor && served != attempted {
		return commitKnown
	}
	return commitUnknown
}

func (h *handle) servedID() (id int, ok bool) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if recover() != nil {
			id, ok = 0, false
		}
	}()
	tx, err := h.begin(false)
	if err != nil {
		return 0, false
	}
	defer func() { _ = tx.Rollback() }()
	return tx.ID(), true
}
