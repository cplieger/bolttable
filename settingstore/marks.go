package settingstore

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/cplieger/bolttable"
)

// processComponent is the component a boot-only path waits for: the
// process's next start.
const processComponent = "process"

// Component is what takes a changed value: Name is the code a restart mark
// carries, and Label and Kind the words a screen shows for it ("Restart
// <Label> to apply", "Waiting for <Label>").
type Component struct {
	Name  string        `json:"-"`
	Label string        `json:"label"`
	Kind  ComponentKind `json:"kind"`
}

// ComponentKind is how a component takes a changed value.
type ComponentKind string

// The kinds of component.
const (
	// ComponentRestart takes its values when it restarts.
	ComponentRestart ComponentKind = "restart"
	// ComponentHost takes its values when it next reports in.
	ComponentHost ComponentKind = "host"
)

// check refuses a component a mark cannot carry or a screen cannot show;
// "process" is the store's own.
func (c *Component) check() error {
	switch {
	case c.Name == "" || c.Name == processComponent:
		return fmt.Errorf("component name %q is empty or the store's own %q", c.Name, processComponent)
	case strings.TrimSpace(c.Label) == "":
		return fmt.Errorf("component %s has no label", c.Name)
	case c.Kind != ComponentRestart && c.Kind != ComponentHost:
		return fmt.Errorf("component %s has kind %q, not %q or %q", c.Name, c.Kind, ComponentRestart, ComponentHost)
	}
	return nil
}

// mark records in r the component each changed path waits for: a
// boot-only path waits for the process's next start, and a path pending
// maps waits for its component, which r describes. A component the
// section declares that fails its check refuses the write, naming the
// path.
func (sec *sectionSpec[D]) mark(r *row, changed []string) error {
	for _, p := range changed {
		if sec.isBootOnly(p) {
			r.Marks[p] = processComponent
			continue
		}
		if sec.pending == nil {
			continue
		}
		c, ok := sec.pending(p)
		if !ok {
			continue
		}
		if err := c.check(); err != nil {
			return fmt.Errorf("settingstore: the component section %s declares for %s: %w", sec.name, p, err)
		}
		r.Marks[p] = c.Name
		r.Components[c.Name] = c
	}
	return nil
}

func (sec *sectionSpec[D]) isBootOnly(path string) bool {
	for _, b := range sec.bootOnly {
		if path == b || strings.HasPrefix(path, b+".") {
			return true
		}
	}
	return false
}

// pruneComponents drops the components no mark of r names, so the row
// describes exactly what its marks wait for.
func pruneComponents(r *row) {
	named := map[string]bool{}
	for _, c := range r.Marks {
		named[c] = true
	}
	maps.DeleteFunc(r.Components, func(name string, _ Component) bool { return !named[name] })
}

// checkComponents refuses a stored row whose marks name a component it
// does not describe, or describes one that fails its check.
func checkComponents(r *row) error {
	for name, c := range r.Components {
		c.Name = name
		if err := c.check(); err != nil {
			return formatError("the document row's %v", err)
		}
		r.Components[name] = c
	}
	for path, name := range r.Marks {
		if _, ok := r.Components[name]; !ok && name != processComponent {
			return formatError("the restart mark of %s names the component %q, which the row does not describe", path, name)
		}
	}
	return nil
}

// components answers every component r's marks name, "process" labelled
// with the app's name.
func (s *Store[D]) components(r *row) map[string]Component {
	out := make(map[string]Component, len(r.Components)+1)
	for _, name := range r.Marks {
		if name == processComponent {
			out[name] = Component{Name: name, Label: s.c.app, Kind: ComponentRestart}
		} else if c, ok := r.Components[name]; ok {
			out[name] = c
		}
	}
	return out
}

// ClearPending deletes the restart marks of component, which has taken its
// values, in one commit; Current answers the marks left before it returns.
// The document and its revisions do not move. A clear that cannot commit,
// the handle closed included, is logged at WARN and leaves the marks, so
// the component's next report clears them. While the store is quiesced the
// call is held; quiesce decides whether it applies.
func (s *Store[D]) ClearPending(component string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hold.holders > 0 {
		s.hold.clears[component] = struct{}{}
		return
	}
	s.clearMarks(map[string]struct{}{component: {}})
}

// clearMarks deletes the marks of every component in components in one
// commit, none when no mark is theirs; s.mu is held.
func (s *Store[D]) clearMarks(components map[string]struct{}) {
	if o := s.open(); o != nil && !hasMark(o.row.Marks, components) {
		return
	}
	var next *opened[D]
	err := s.c.live.Update(context.Background(), func(tx *bolttable.Tx) error {
		o := s.state.Load()
		r := o.row.clone()
		maps.DeleteFunc(r.Marks, func(_, c string) bool {
			_, ok := components[c]
			return ok
		})
		if err := s.writeRow(context.Background(), tx, r, nil); err != nil {
			return err
		}
		next = s.build(s.c.live.Epoch(), r, o.stored, o.unreadable)
		return nil
	})
	if err != nil {
		s.logger.Warn("settingstore: the restart marks of a component were not cleared",
			"store", s.c.name, "components", slices.Sorted(maps.Keys(components)), "err", err)
		return
	}
	s.replace(next)
}

func hasMark(marks map[string]string, components map[string]struct{}) bool {
	for _, c := range marks {
		if _, ok := components[c]; ok {
			return true
		}
	}
	return false
}
