package bolttable

import (
	"fmt"
	"strings"
)

// devTag is the library tag whose open refuses a plan needing a step it
// lacks; set r1 ships the steps and deletes the refusal.
const devTag = "v2.0.0-dev.1"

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

// blockedError is the ErrUpgradeBlocked refusal naming the tag and each
// step with its table and declaration.
func blockedError(steps []blockedStep) error {
	parts := make([]string, 0, len(steps))
	for _, b := range steps {
		parts = append(parts, fmt.Sprintf("table %q needs %s for %s", b.table, b.step, b.declaration))
	}
	return fmt.Errorf("%w: %s lacks a step this open needs: %s", ErrUpgradeBlocked, devTag, strings.Join(parts, "; "))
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
