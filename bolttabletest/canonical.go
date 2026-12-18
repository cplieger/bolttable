package bolttabletest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// CheckCanonical checks V's Canonical method over cases, each a list of
// values of one meaning. For every value, the call leaves the value as
// encoding/json sees it through a pointer, as JSON[V] does, and JSON[V]
// encodes the answer and the answer's Canonical() to the same bytes
// (idempotent by encoding). Every value of one case encodes to the same
// bytes, and values of different cases encode to different bytes, so a
// Canonical that merges two meanings fails, naming both case indexes and
// never a value.
func CheckCanonical[V bolttable.Canonical[V]](t testing.TB, cases [][]V) {
	t.Helper()
	c := bolttable.JSON[V](bolttable.JSONOptions{})
	caseOf := make(map[string]int)
	for i, values := range cases {
		first, firstJ := []byte(nil), 0
		merged := make(map[int]bool)
		for j, v := range values {
			got, ok := checkCanonicalValue(t, c, v, fmt.Sprintf("case %d value %d", i, j))
			if !ok {
				continue
			}
			switch {
			case first == nil:
				first, firstJ = got, j
			case !bytes.Equal(got, first):
				t.Errorf("case %d value %d: JSON stores %s, and %s for value %d of the same meaning", i, j, got, first, firstJ)
			}
			switch k, seen := caseOf[string(got)]; {
			case !seen:
				caseOf[string(got)] = i
			case k != i && !merged[k]:
				merged[k] = true
				t.Errorf("case %d and case %d encode to the same bytes: Canonical merges two meanings", k, i)
			}
		}
	}
}

func checkCanonicalValue[V bolttable.Canonical[V]](t testing.TB, c bolttable.Codec[V], v V, at string) ([]byte, bool) {
	t.Helper()
	before, err := json.Marshal(&v)
	if err != nil {
		t.Errorf("%s: %v", at, err)
		return nil, false
	}
	answer := v.Canonical()
	if after, _ := json.Marshal(&v); !bytes.Equal(after, before) {
		t.Errorf("%s: Canonical changed the value it was called on from %s to %s", at, before, after)
	}
	got, err := c.Append(nil, &v)
	if err != nil {
		t.Errorf("%s: %v", at, err)
		return nil, false
	}
	if again, err := c.Append(nil, &answer); err != nil || !bytes.Equal(again, got) {
		t.Errorf("%s: JSON stores %s for the value and %s (%v) for its Canonical answer", at, got, again, err)
	}
	return got, true
}
