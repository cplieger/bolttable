package bolttable_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

func TestLayoutMarker(t *testing.T) {
	if err := bolttable.CheckLayout([]byte{0, 0, 0, 4}, true); bolttable.ServedLayout != 4 || err != nil {
		t.Errorf("this build serves layout %d and answers %v for 4, want 4 and nil", bolttable.ServedLayout, err)
	}
	for _, c := range []struct {
		value []byte
		ok    bool
		want  error
		says  string
	}{
		{nil, false, bolttable.ErrFormat, "no layout record"},
		{[]byte{0, 0, 0, 0}, true, bolttable.ErrFormat, "layout 0"},
		{[]byte{0, 0, 0, 3}, true, bolttable.ErrFormat, "layout 3"},
		{[]byte{0, 0, 0, 5}, true, bolttable.ErrNewerBuild, "layout is 5, this build knows 4"},
		{[]byte{1, 0, 0, 4}, true, bolttable.ErrNewerBuild, "layout is 16777220"},
		{[]byte{}, true, bolttable.ErrCorrupt, ""},
		{[]byte{0, 0, 3}, true, bolttable.ErrCorrupt, ""},
		{[]byte{0, 0, 0, 0, 4}, true, bolttable.ErrCorrupt, ""},
	} {
		if err := bolttable.CheckLayout(c.value, c.ok); !errors.Is(err, c.want) || !strings.Contains(err.Error(), c.says) {
			t.Errorf("layout %x: %v, want %v saying %q", c.value, err, c.want, c.says)
		}
	}
}
