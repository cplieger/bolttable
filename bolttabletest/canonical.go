package bolttabletest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// CheckCanonical checks V's Canonical method over cases, each a list of
// values of one meaning. For every value, the call leaves the value's
// own encoding/json bytes as they were before it, and JSON[V] encodes
// the answer and the answer's Canonical() to the same bytes (idempotent
// by encoding). Every value of one case encodes to the same bytes, and
// values of different cases encode to different bytes; that failure names
// both case indexes and never a value.
func CheckCanonical[V bolttable.Canonical[V]](t testing.TB, cases [][]V) {
	t.Helper()
	c := bolttable.JSON[V](bolttable.JSONOptions{})
	caseOf := make(map[string]int, len(cases))
	for i, values := range cases {
		first, firstJ := []byte(nil), 0
		for j, v := range values {
			got, ok := checkCanonicalValue(t, c, v, fmt.Sprintf("case %d value %d", i, j))
			switch {
			case !ok:
			case first == nil:
				first, firstJ = got, j
			case !bytes.Equal(got, first):
				t.Errorf("case %d value %d: JSON stores %s, and %s for value %d of the same meaning", i, j, got, first, firstJ)
			}
		}
		if first == nil {
			continue
		}
		if k, ok := caseOf[string(first)]; ok {
			t.Errorf("case %d and case %d encode to the same bytes: Canonical merges two meanings", k, i)
		} else {
			caseOf[string(first)] = i
		}
	}
}

// checkCanonicalValue checks one value's first two properties and answers
// the bytes JSON stores for it, or false when it cannot be encoded.
func checkCanonicalValue[V bolttable.Canonical[V]](t testing.TB, c bolttable.Codec[V], v V, at string) ([]byte, bool) {
	t.Helper()
	before, err := json.Marshal(v)
	if err != nil {
		t.Errorf("%s: %v", at, err)
		return nil, false
	}
	answer := v.Canonical()
	if after, _ := json.Marshal(v); !bytes.Equal(after, before) {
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
