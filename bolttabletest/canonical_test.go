package bolttabletest_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/cplieger/bolttable/v2/bolttabletest"
)

// sortedSet is a set held as a slice whose Canonical sorts a copy.
type sortedSet struct{ Tags []string }

func (s sortedSet) Canonical() sortedSet {
	return sortedSet{Tags: slices.Sorted(slices.Values(s.Tags))}
}

// inPlaceSet sorts the slice its receiver shares with the caller.
type inPlaceSet struct{ Tags []string }

func (s inPlaceSet) Canonical() inPlaceSet {
	slices.Sort(s.Tags)
	return s
}

// countUp answers a value whose own Canonical answers another one.
type countUp struct{ N int }

func (c countUp) Canonical() countUp { return countUp{N: c.N + 1} }

// cloneSet keeps its tags' order, so two orders keep two encodings.
type cloneSet struct{ Tags []string }

func (s cloneSet) Canonical() cloneSet { return cloneSet{Tags: slices.Clone(s.Tags)} }

// erasedSet's Canonical answers the zero value, merging every meaning.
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
	wantFail(t, "a Canonical that sorts its receiver's slice", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]inPlaceSet{{{Tags: []string{"b", "a"}}}})
	}), "case 0 value 0", "changed the value it was called on", `{"Tags":["b","a"]}`)
	wantFail(t, "a Canonical whose answer's Canonical encodes differently", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]countUp{{{N: 1}}})
	}), "case 0 value 0", `{"N":2}`, `{"N":3}`)
	wantFail(t, "a Canonical leaving one meaning two encodings", record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]cloneSet{
			{{Tags: []string{"a"}}},
			{{Tags: []string{"a", "b"}}, {Tags: []string{"b", "a"}}},
		})
	}), "case 1 value 1", `{"Tags":["b","a"]}`, `{"Tags":["a","b"]}`)
	erased := record(t, func(tb testing.TB) {
		bolttabletest.CheckCanonical(tb, [][]erasedSet{
			{{Tags: []string{"a"}}},
			{{Tags: []string{"b"}}},
		})
	})
	wantFail(t, "a Canonical merging two meanings", erased, "case 0", "case 1")
	if out := erased.output(); strings.Contains(out, "Tags") {
		t.Errorf("the failure for merged meanings names a value:\n%s", out)
	}
}
