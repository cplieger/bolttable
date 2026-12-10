package bolttable_test

import (
	"errors"
	"testing"
)

// noEngineErrorCase is one arm of TestNoEngineErrorInAnyChain: run drives
// a path to an engine error and answers the caller's error. A unit that
// adds such a path appends its arm from its own test file's init function.
type noEngineErrorCase struct {
	name string
	run  func(t *testing.T) error
}

var noEngineErrorCases []noEngineErrorCase

func TestNoEngineErrorInAnyChain(t *testing.T) {
	for _, c := range noEngineErrorCases {
		t.Run(c.name, func(t *testing.T) {
			err := c.run(t)
			if err == nil {
				t.Fatal("the path answered nil")
			}
			for _, s := range engineSentinels {
				if errors.Is(err, s) {
					t.Errorf("%v matches the engine's %v", err, s)
				}
			}
		})
	}
}
