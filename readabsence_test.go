package bolttable_test

import "testing"

// readAbsenceCase is one arm of TestReadErrorsNeverBecomeAbsence: run makes
// one read over an injected read failure or stored bytes that do not
// decode, and answers what the read told its caller. A unit that adds a
// read appends its arm from its own test file's init function.
type readAbsenceCase struct {
	run  func(t *testing.T) readAnswer
	name string
}

// readAnswer is one read's answer: found for a by-key read, the rows or
// entries a scan visited, the total for a counter, and the error.
type readAnswer struct {
	err     error
	visited int
	total   int64
	found   bool
}

var readAbsenceCases []readAbsenceCase

func TestReadErrorsNeverBecomeAbsence(t *testing.T) {
	for _, c := range readAbsenceCases {
		t.Run(c.name, func(t *testing.T) {
			got := c.run(t)
			if got.err == nil {
				t.Fatalf("the read answered no error (found %v, %d visited, total %d)", got.found, got.visited, got.total)
			}
			if got.found || got.visited != 0 || got.total != 0 {
				t.Errorf("the read answered %v beside found %v, %d visited, total %d", got.err, got.found, got.visited, got.total)
			}
		})
	}
}
