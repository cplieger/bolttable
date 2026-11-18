package changefeed

import (
	"fmt"

	"github.com/cplieger/bolttable"
)

// WithParents builds a BeforeCommit that returns every touched subject, then
// each parent subject parents names for it, deduplicated in first-seen order.
// A parents error fails the transaction. It panics on a nil parents.
func WithParents(parents func(tx *bolttable.Tx, s bolttable.Subject) ([]bolttable.Subject, error)) func(*bolttable.Tx, *bolttable.Pending) ([]bolttable.Subject, error) {
	if parents == nil {
		panic("changefeed: WithParents with a nil parents function")
	}
	return func(tx *bolttable.Tx, p *bolttable.Pending) ([]bolttable.Subject, error) {
		out := make([]bolttable.Subject, 0, len(p.Touched))
		seen := make(map[string]struct{}, len(p.Touched))
		add := func(s bolttable.Subject) {
			if _, dup := seen[string(s)]; !dup {
				seen[string(s)] = struct{}{}
				out = append(out, s)
			}
		}
		for _, s := range p.Touched {
			add(s)
		}
		for _, s := range p.Touched {
			got, err := parents(tx, s)
			if err != nil {
				return nil, fmt.Errorf("changefeed: parents of subject %x: %w", []byte(s), err)
			}
			for _, q := range got {
				add(q)
			}
		}
		return out, nil
	}
}
