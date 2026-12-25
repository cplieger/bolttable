package bolttabletest_test

import (
	"encoding/json"
	"errors"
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

// The private sets' JSON form belongs to their pointer, which a marshal of
// the value never calls.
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

type strictSet struct{ tags []string }

func (s *strictSet) MarshalJSON() ([]byte, error) {
	if !slices.IsSorted(s.tags) {
		return nil, errors.New("unsorted tags")
	}
	return json.Marshal(s.tags)
}

func (s strictSet) Canonical() strictSet {
	return strictSet{tags: slices.Sorted(slices.Values(s.tags))}
}

type countUp struct{ N int }

func (c countUp) Canonical() countUp { return countUp{N: c.N + 1} }

type settling struct {
	calls *int
	N     int
}

func (s settling) Canonical() settling {
	*s.calls++
	return settling{calls: s.calls, N: min(*s.calls, 2)}
}

type cloneSet struct{ Tags []string }

func (s cloneSet) Canonical() cloneSet { return cloneSet{Tags: slices.Clone(s.Tags)} }

type lowerSet struct{ Tags []string }

func (s lowerSet) Canonical() lowerSet {
	out := make([]string, len(s.Tags))
	for i, tag := range s.Tags {
		out[i] = strings.ToLower(tag)
	}
	return lowerSet{Tags: out}
}

type erasedSet struct{ Tags []string }

func (erasedSet) Canonical() erasedSet { return erasedSet{Tags: []string{"erased-answer"}} }

type tagRow struct{ Tags []string }

func (r tagRow) Canonical() *tagRow { return &tagRow{Tags: slices.Sorted(slices.Values(r.Tags))} }

type canonicalValue interface{ Canonical() canonicalValue }

func TestCheckCanonical(t *testing.T) {
	t.Run("a correct Canonical", func(t *testing.T) {
		wantPass(t, "a correct Canonical", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]sortedSet{
				{{Tags: []string{"b", "a"}}, {Tags: []string{"a", "b"}}},
				{{}},
				{{Tags: []string{"c"}}},
			})
		}))
	})
	t.Run("a correct Canonical of a type whose pointer has the JSON form", func(t *testing.T) {
		wantPass(t, "a pointer JSON form", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]privateSorted{
				{{tags: []string{"b", "a"}}, {tags: []string{"a", "b"}}},
				{{tags: []string{"c"}}},
			})
		}))
	})
	t.Run("a correct Canonical whose JSON form refuses other forms", func(t *testing.T) {
		wantPass(t, "a strict JSON form", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]strictSet{{{tags: []string{"b", "a"}}, {tags: []string{"a", "b"}}}})
		}))
	})
	t.Run("a Canonical that sorts its receiver's slice", func(t *testing.T) {
		wantFail(t, "an in-place sort", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]inPlaceSet{{{Tags: []string{"b", "a"}}}})
		}), "case 0 value 0", "changed the value it was called on", `{"Tags":["b","a"]}`)
	})
	t.Run("a Canonical that sorts a slice only its pointer's JSON form shows", func(t *testing.T) {
		wantFail(t, "an in-place sort behind a pointer JSON form", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]privateSet{{{tags: []string{"b", "a"}}}})
		}), "case 0 value 0", "changed the value it was called on", `["b","a"]`)
	})
	t.Run("a Canonical whose answer's Canonical encodes differently", func(t *testing.T) {
		wantFail(t, "a Canonical that is not idempotent", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]countUp{{{N: 1}}})
		}), "case 0 value 0", `{"N":2}`, `{"N":3}`)
	})
	t.Run("a Canonical whose first answer differs from the next", func(t *testing.T) {
		wantFail(t, "a Canonical that changes between calls", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]settling{{{calls: new(int)}}})
		}), "case 0 value 0", `{"N":2}`, `{"N":1}`)
	})
	t.Run("a Canonical leaving one meaning two encodings", func(t *testing.T) {
		wantFail(t, "two encodings of one meaning", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]cloneSet{
				{{Tags: []string{"a"}}},
				{{Tags: []string{"a", "b"}}, {Tags: []string{"b", "a"}}},
			})
		}), "case 1 value 1", `{"Tags":["b","a"]}`, `{"Tags":["a","b"]}`)
	})
	t.Run("a second encoding of one case that another case also has", func(t *testing.T) {
		wantFail(t, "a collision on a second encoding", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]lowerSet{
				{{Tags: []string{"x"}}, {Tags: []string{"Y"}}},
				{{Tags: []string{"y"}}},
			})
		}), "case 0 value 1", "case 0 and case 1 encode to the same bytes")
	})
	t.Run("a Canonical merging three meanings", func(t *testing.T) {
		erased := record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]erasedSet{
				{{Tags: []string{"merged-one"}}},
				{{Tags: []string{"merged-two"}}},
				{{Tags: []string{"merged-three"}}},
			})
		})
		wantFail(t, "merged meanings", erased, "case 0 and case 1", "case 0 and case 2", "case 1 and case 2")
		for _, value := range []string{"merged-one", "merged-two", "merged-three", "erased-answer", "Tags"} {
			if out := erased.output(); strings.Contains(out, value) {
				t.Errorf("the failure for merged meanings holds %s:\n%s", value, out)
			}
		}
	})
	t.Run("a pointer type", func(t *testing.T) {
		wantFail(t, "a pointer type", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]*tagRow{{nil}})
		}), "neither a pointer nor an interface")
	})
	t.Run("an interface type", func(t *testing.T) {
		wantFail(t, "an interface type", record(t, func(tb testing.TB) {
			bolttabletest.CheckCanonical(tb, [][]canonicalValue{{nil}})
		}), "neither a pointer nor an interface")
	})
}
