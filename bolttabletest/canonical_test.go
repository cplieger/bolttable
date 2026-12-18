package bolttabletest_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2/bolttabletest"
)

type sortedSet struct{ Tags []string }

func (s sortedSet) Canonical() sortedSet {
	return sortedSet{Tags: slices.Sorted(slices.Values(s.Tags))}
}

type inPlaceSet struct{ Tags []string }

func (s inPlaceSet) Canonical() inPlaceSet {
	slices.Sort(s.Tags)
	return s
}

// privateSet's JSON form belongs to its pointer, which a marshal of the
// value never calls.
type privateSet struct{ tags []string }

func (s *privateSet) MarshalJSON() ([]byte, error) { return json.Marshal(s.tags) }

func (s privateSet) Canonical() privateSet {
	slices.Sort(s.tags)
	return s
}

type privateSorted struct{ tags []string }

func (s *privateSorted) MarshalJSON() ([]byte, error) { return json.Marshal(s.tags) }

func (s privateSorted) Canonical() privateSorted {
	return privateSorted{tags: slices.Sorted(slices.Values(s.tags))}
}

type countUp struct{ N int }

func (c countUp) Canonical() countUp { return countUp{N: c.N + 1} }

type cloneSet struct{ Tags []string }

func (s cloneSet) Canonical() cloneSet { return cloneSet{Tags: slices.Clone(s.Tags)} }

type erasedSet struct{ Tags []string }

func (erasedSet) Canonical() erasedSet { return erasedSet{} }

func TestCheckCanonical(t *testing.T) {
	wantPass(t, "a correct Canonical", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]sortedSet{
			{{Tags: []string{"b", "a"}}, {Tags: []string{"a", "b"}}},
			{{}},
			{{Tags: []string{"c"}}},
		})
	}))
	wantPass(t, "a correct Canonical of a type whose pointer has the JSON form", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]privateSorted{{{tags: []string{"b", "a"}}, {tags: []string{"a", "b"}}}})
	}))
	wantFail(t, "a Canonical that sorts its receiver's slice", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]inPlaceSet{{{Tags: []string{"b", "a"}}}})
	}), "case 0 value 0", "changed the value it was called on", `{"Tags":["b","a"]}`)
	wantFail(t, "a Canonical that sorts a slice only its pointer's JSON form shows", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]privateSet{{{tags: []string{"b", "a"}}}})
	}), "case 0 value 0", "changed the value it was called on", `["b","a"]`)
	wantFail(t, "a Canonical whose answer's Canonical encodes differently", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]countUp{{{N: 1}}})
	}), "case 0 value 0", `{"N":2}`, `{"N":3}`)
	wantFail(t, "a Canonical leaving one meaning two encodings", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]cloneSet{
			{{Tags: []string{"a"}}},
			{{Tags: []string{"a", "b"}}, {Tags: []string{"b", "a"}}},
		})
	}), "case 1 value 1", `{"Tags":["b","a"]}`, `{"Tags":["a","b"]}`)
	wantFail(t, "a second encoding of one case that another case also has", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]cloneSet{
			{{Tags: []string{"a", "b"}}, {Tags: []string{"b", "a"}}},
			{{Tags: []string{"b", "a"}}},
		})
	}), "case 0 value 1", "case 0 and case 1 encode to the same bytes")
	erased := record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]erasedSet{
			{{Tags: []string{"a"}}},
			{{Tags: []string{"b"}}},
		})
	})
	wantFail(t, "a Canonical merging two meanings", erased, "case 0 and case 1")
	for _, value := range []string{"Tags", `"a"`, `"b"`} {
		if out := erased.output(); strings.Contains(out, value) {
			t.Errorf("the failure for merged meanings holds %s:\n%s", value, out)
		}
	}
}
