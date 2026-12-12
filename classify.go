package bolttable

import (
	"fmt"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
)

// modulePath is the module whose linked version a refusal names.
const modulePath = "github.com/cplieger/bolttable/v2"

// readBuildInfo is the build-info read, a seam for tests.
var readBuildInfo = debug.ReadBuildInfo

// linkedVersion names the bolttable the build links, read once: "bolttable
// <version>", or "this build of bolttable" when bolttable is the main
// module at (devel), a directory replaces it or the build has no info.
var linkedVersion = sync.OnceValue(linkedVersionOf)

func linkedVersionOf() string {
	const unknown = "this build of bolttable"
	info, ok := readBuildInfo()
	if !ok || info == nil {
		return unknown
	}
	m := &info.Main
	if m.Path != modulePath {
		i := slices.IndexFunc(info.Deps, func(d *debug.Module) bool { return d.Path == modulePath })
		if i < 0 {
			return unknown
		}
		m = info.Deps[i]
		if m.Replace != nil {
			m = m.Replace
		}
	}
	if m.Version == "" || m.Version == "(devel)" {
		return unknown
	}
	return "bolttable " + m.Version
}

// The steps the dev tag lacks, each named by the action the
// classification resolved.
const (
	stepClear           = "the clear"
	stepClearConstraint = stepClear + " (" + string(FindingConstraint) + ")"
	stepClearDescriptor = stepClear + " (" + string(FindingDescriptor) + ")"
	stepRebuild         = "the rebuild"
	stepUniqueBuild     = "the unique-index build"
	stepRemoval         = "the constraint removal"
)

// blockedStep is a step a table's plan needs that this tag lacks, with
// the declaration that needs it.
type blockedStep struct {
	table, step, declaration string
}

func (c *comparison) block(d *tableDef, step, declaration string) {
	c.blocked = append(c.blocked, blockedStep{table: d.id, step: step, declaration: declaration})
}

// blockedError is the ErrUpgradeBlocked refusal naming the linked version
// and each step with its table and declaration.
func blockedError(steps []blockedStep) error {
	parts := make([]string, 0, len(steps))
	for _, b := range steps {
		parts = append(parts, fmt.Sprintf("table %q needs %s for %s", b.table, b.step, b.declaration))
	}
	return fmt.Errorf("%w: %s lacks a step this open needs: %s", ErrUpgradeBlocked, linkedVersion(), strings.Join(parts, "; "))
}

// declaration names the index or counter id as a finding does.
func (id derivedID) declaration() string {
	kind := "counter"
	switch id.kind {
	case 'u':
		kind = "unique index"
	case 'i':
		kind = "index"
	}
	return kind + " " + id.name + " (revision " + id.revision + ")"
}
