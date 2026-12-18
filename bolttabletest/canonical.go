package bolttabletest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/v2"
)

// CheckCanonical checks V's Canonical method over cases, each a list of
// values of one meaning; V is neither a pointer nor an interface type, as
// JSON requires to detect it. For every value, the call leaves the value
// as encoding/json sees it through a pointer, and JSON[V] stores the
// answer's encoding for the value and for the answer (idempotent by
// encoding). Every value of one case encodes to the same bytes, and
// values of different cases encode to different bytes, so a Canonical that
// merges two meanings fails, naming both case indexes and never a value.
func CheckCanonical[V bolttable.Canonical[V]](t testing.TB, cases [][]V) {
	t.Helper()
	if k := reflect.TypeFor[V]().Kind(); k == reflect.Pointer || k == reflect.Interface {
		t.Errorf("CheckCanonical of %v: JSON detects Canonical only on a type that is neither a pointer nor an interface", reflect.TypeFor[V]())
		return
	}
	c := bolttable.JSON[V](bolttable.JSONOptions{})
	holders := make(map[string][]int)
	for i, values := range cases {
		encodings := checkCanonicalCase(t, c, i, values)
		mergedWith := make(map[int]bool)
		for _, e := range encodings {
			for _, k := range holders[e] {
				mergedWith[k] = true
			}
		}
		for _, k := range slices.Sorted(maps.Keys(mergedWith)) {
			t.Errorf("case %d and case %d encode to the same bytes: Canonical merges two meanings", k, i)
		}
		for _, e := range encodings {
			holders[e] = append(holders[e], i)
		}
	}
}

// checkCanonicalCase checks the values of case i and answers the distinct
// encodings JSON stores for them.
func checkCanonicalCase[V bolttable.Canonical[V]](t testing.TB, c bolttable.Codec[V], i int, values []V) []string {
	t.Helper()
	var encodings []string
	firstJ := 0
	for j, v := range values {
		got, ok := checkCanonicalValue(t, c, v, fmt.Sprintf("case %d value %d", i, j))
		switch {
		case !ok:
		case len(encodings) == 0:
			encodings, firstJ = append(encodings, string(got)), j
		case string(got) != encodings[0]:
			t.Errorf("case %d value %d: JSON stores %s, and %s for value %d of the same meaning", i, j, got, encodings[0], firstJ)
			if !slices.Contains(encodings, string(got)) {
				encodings = append(encodings, string(got))
			}
		}
	}
	return encodings
}

func checkCanonicalValue[V bolttable.Canonical[V]](t testing.TB, c bolttable.Codec[V], v V, at string) ([]byte, bool) {
	t.Helper()
	before, beforeErr := json.Marshal(&v)
	answer := v.Canonical()
	if after, afterErr := json.Marshal(&v); !bytes.Equal(after, before) || (afterErr == nil) != (beforeErr == nil) {
		t.Errorf("%s: Canonical changed the value it was called on from %s (%v) to %s (%v)", at, before, beforeErr, after, afterErr)
	}
	got, err := c.Append(nil, &v)
	if err != nil {
		t.Errorf("%s: %v", at, err)
		return nil, false
	}
	if want, err := json.Marshal(&answer); err != nil || !bytes.Equal(got, want) {
		t.Errorf("%s: JSON stores %s for the value, and its Canonical answer encodes to %s (%v)", at, got, want, err)
	}
	if again, err := c.Append(nil, &answer); err != nil || !bytes.Equal(again, got) {
		t.Errorf("%s: JSON stores %s for the value and %s (%v) for its Canonical answer", at, got, again, err)
	}
	return got, true
}
