package bolttable_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// corruptProducerCase is one arm of TestCorruptErrorProducers: run drives
// one call over one kind of damage and answers its error, which must be a
// *CorruptError holding want's fields; want.Subject nil means the error's
// Subject must be empty. A unit that adds a producer appends its arm from
// its own test file's init function.
type corruptProducerCase struct {
	run  func(t *testing.T) (want bolttable.CorruptError, err error)
	name string
}

var corruptProducerCases []corruptProducerCase

func TestCorruptErrorProducers(t *testing.T) {
	for _, c := range corruptProducerCases {
		t.Run(c.name, func(t *testing.T) {
			want, err := c.run(t)
			ce, ok := errors.AsType[*bolttable.CorruptError](err)
			if !ok {
				t.Fatalf("%v, want a *CorruptError", err)
			}
			if ce.Namespace != want.Namespace || ce.Table != want.Table || ce.Record != want.Record || ce.Index != want.Index || ce.Key != want.Key || ce.What != want.What {
				t.Errorf("%#v, want %#v", ce, want)
			}
			if !bytes.Equal(ce.Subject, want.Subject) {
				t.Errorf("Subject = %x, want %x", ce.Subject, want.Subject)
			}
			if !errors.Is(err, bolttable.ErrCorrupt) {
				t.Errorf("%v does not match ErrCorrupt", err)
			}
		})
	}
}
