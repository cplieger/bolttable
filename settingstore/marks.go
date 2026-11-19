package settingstore

import (
	"context"
	"maps"
	"strings"

	"github.com/cplieger/bolttable"
)

// mark records in marks the component each changed path waits for: a
// boot-only path waits for the process's next start, and a path pending
// maps waits for its component.
func (sec *sectionSpec[D]) mark(marks map[string]string, changed []string) {
	for _, p := range changed {
		if sec.isBootOnly(p) {
			marks[p] = "process"
			continue
		}
		if sec.pending == nil {
			continue
		}
		if component, ok := sec.pending(p); ok && component != "" {
			marks[p] = component
		}
	}
}

func (sec *sectionSpec[D]) isBootOnly(path string) bool {
	for _, b := range sec.bootOnly {
		if path == b || strings.HasPrefix(path, b+".") {
			return true
		}
	}
	return false
}

// ClearPending deletes the restart marks of component, which has taken its
// values, in one commit; Current answers the marks left before it returns.
// The document and its revisions do not move. A clear that cannot commit,
// the handle closed included, is logged at WARN and leaves the marks, so
// the component's next report clears them.
func (s *Store[D]) ClearPending(component string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o := s.open(); o != nil && !hasMark(o.row.Marks, component) {
		return
	}
	var next *opened[D]
	err := s.c.live.Update(context.Background(), func(tx *bolttable.Tx) error {
		o := s.state.Load()
		r := o.row.clone()
		maps.DeleteFunc(r.Marks, func(_, c string) bool { return c == component })
		if err := s.writeRow(tx, r, nil); err != nil {
			return err
		}
		next = s.build(s.c.live.Epoch(), r, o.stored, o.unreadable)
		return nil
	})
	if err != nil {
		s.logger.Warn("settingstore: the restart marks of a component were not cleared",
			"store", s.c.name, "component", component, "err", err)
		return
	}
	s.replace(next)
}

func hasMark(marks map[string]string, component string) bool {
	for _, c := range marks {
		if c == component {
			return true
		}
	}
	return false
}
