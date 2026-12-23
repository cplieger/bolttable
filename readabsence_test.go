package bolttable_test

import "testing"

// Register each new read's failure cases in readAbsenceCases from its
// test file's init. Return the error and result from the same read.
type readAbsenceCase struct {
	run  func(t *testing.T) readAnswer
	name string
}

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
