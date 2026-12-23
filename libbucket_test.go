package bolttable_test

import (
	"errors"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func init() {
	typedErrors = append(typedErrors, typedRow{
		name:  "LayoutError",
		err:   &bolttable.LayoutError{Stored: 4, Served: 3},
		match: bolttable.ErrNewerBuild, class: bolttable.ClassNewer, outcome: refused,
		parts: []string{"layout 4", "serves 3"},
	})
}

// layoutMarkerArm is one arm of TestLayoutMarker over an open. A unit that
// adds an open appends its arm from its own test file's init function.
type layoutMarkerArm struct {
	name string
	run  func(t *testing.T)
}

var layoutMarkerArms []layoutMarkerArm

func corruptRecord(err error, rec bolttable.LibraryRecord) *bolttable.CorruptError {
	ce, ok := errors.AsType[*bolttable.CorruptError](err)
	if !ok || ce == nil || ce.What != bolttable.CorruptRecord || ce.Namespace != "bolttable" || ce.Table != "" || ce.Record != rec {
		return nil
	}
	return ce
}

func TestLayoutMarker(t *testing.T) {
	for _, a := range layoutMarkerArms {
		t.Run(a.name, a.run)
	}
	if bolttable.ServedLayout != 3 {
		t.Errorf("this build serves layout %d, want 3", bolttable.ServedLayout)
	}
	if err := bolttable.CheckLayout([]byte{0, 0, 0, 3}, true); err != nil {
		t.Errorf("the served layout: %v", err)
	}
	for _, c := range []struct {
		name  string
		value []byte
		ok    bool
	}{
		{"absent", nil, false},
		{"layout 2, the earlier development tags'", []byte{0, 0, 0, 2}, true},
		{"layout 1", []byte{0, 0, 0, 1}, true},
		{"layout 0", []byte{0, 0, 0, 0}, true},
	} {
		if err := bolttable.CheckLayout(c.value, c.ok); !errors.Is(err, bolttable.ErrFormat) {
			t.Errorf("%s: %v, want ErrFormat", c.name, err)
		}
	}
	for _, v := range [][]byte{{0, 0, 0, 4}, {0xff, 0xff, 0xff, 0xff}, {1, 0, 0, 3}} {
		err := bolttable.CheckLayout(v, true)
		le, ok := errors.AsType[*bolttable.LayoutError](err)
		stored := uint32(v[0])<<24 | uint32(v[1])<<16 | uint32(v[2])<<8 | uint32(v[3])
		if !ok || le.Stored != stored || le.Served != 3 || !errors.Is(err, bolttable.ErrNewerBuild) {
			t.Errorf("layout %x: %v, want *LayoutError{Stored: %d, Served: 3}", v, err, stored)
		}
	}
	for _, v := range [][]byte{{}, {0, 0, 3}, {0, 0, 0, 0, 3}} {
		if err := bolttable.CheckLayout(v, true); corruptRecord(err, bolttable.LibraryLayout) == nil {
			t.Errorf("a layout of %d bytes: %v, want the layout's CorruptRecord", len(v), err)
		}
	}
}
